#!/usr/bin/env node
/**
 * orchestrate-fable-sonnet.mjs — Fable-orchestrated, Sonnet-worker pipeline
 *
 * A tiered multi-agent orchestrator that runs a single task through three
 * phases, each pinned to a specific model:
 *
 *   1. PLAN     (Fable 5)   Decompose the task into independent worker subtasks.
 *   2. WORK     (Sonnet 5)  Execute every subtask in parallel, one worker each.
 *   3. REVIEW   (Fable 5)   Review + synthesize all worker output into the
 *                           final answer, flagging gaps and contradictions.
 *
 * This mirrors the 3-tier routing philosophy in CLAUDE.md (cheap-capable
 * workers, frontier reasoning at the planning/review boundaries) but pins the
 * tiers explicitly rather than routing by measured complexity:
 *
 *   Fable 5   → planning + final review   (frontier reasoning, judgement)
 *   Sonnet 5  → parallel execution        (fast, capable, cost-efficient)
 *
 * BACKENDS
 *   real (default)  — spawns `claude -p --model <id>` per phase/worker. Costs
 *                     real API money. Requires the `claude` CLI on PATH.
 *   --mock          — fully offline, deterministic, $0. No `claude` calls.
 *                     Use for CI smoke, pipeline validation, and demos.
 *
 * USAGE
 *   # real run (needs `claude` CLI + credentials)
 *   node scripts/orchestrate-fable-sonnet.mjs --task "Add rate limiting to the API"
 *
 *   # offline pipeline check ($0, no LLM)
 *   node scripts/orchestrate-fable-sonnet.mjs --task "demo" --mock
 *
 *   # tune fan-out + concurrency, restrict worker tools, custom workdir
 *   node scripts/orchestrate-fable-sonnet.mjs \
 *     --task "Refactor the auth module and add tests" \
 *     --max-workers 5 --concurrency 3 \
 *     --worker-tools "Read,Edit,Write,Bash,Grep,Glob" \
 *     --cwd ./v3/@claude-flow/cli
 *
 * KEY FLAGS
 *   --task <str>          The task to orchestrate (required).
 *   --task-file <path>    Read the task from a file instead of --task.
 *   --mock                Offline deterministic backend ($0, no LLM).
 *   --max-workers <n>     Cap on subtasks Fable may create (default 4).
 *   --concurrency <n>     Max workers running at once (default 4).
 *   --orchestrator-model  Model for plan + review (default claude-fable-5).
 *   --worker-model        Model for workers (default claude-sonnet-5).
 *   --worker-tools <csv>  --allowedTools passed to each worker (default: unset).
 *   --cwd <path>          Working dir for worker `claude -p` calls (default: cwd).
 *   --timeout <sec>       Per-phase / per-worker timeout (default 900s).
 *   --out-dir <path>      Where to write the run record
 *                         (default .claude-flow/orchestrator).
 *   --no-save             Do not write a run record to disk.
 *   --json                Print the machine-readable run record to stdout.
 *   -h, --help            Show help.
 *
 * EXIT CODES
 *   0  pipeline completed (review produced)
 *   1  a phase failed (plan/review error, or all workers failed)
 *   2  config error (missing task, bad flag)
 *
 * Model IDs (per CLAUDE.md / repo convention):
 *   Fable 5   claude-fable-5
 *   Sonnet 5  claude-sonnet-5
 *   Opus 4.8  claude-opus-4-8
 *   Haiku 4.5 claude-haiku-4-5-20251001
 *
 * Co-Authored-By: RuFlo <ruv@ruv.net>
 */

import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { readFileSync, mkdirSync, writeFileSync } from 'node:fs';
import path from 'node:path';

const DEFAULTS = {
  orchestratorModel: 'claude-fable-5',
  workerModel: 'claude-sonnet-5',
  maxWorkers: 4,
  concurrency: 4,
  timeoutSec: 900,
  outDir: '.claude-flow/orchestrator',
};

// ---------------------------------------------------------------------------
// Arg parsing
// ---------------------------------------------------------------------------
function parseArgs(argv) {
  const a = {
    task: null,
    taskFile: null,
    mock: false,
    maxWorkers: DEFAULTS.maxWorkers,
    concurrency: DEFAULTS.concurrency,
    orchestratorModel: DEFAULTS.orchestratorModel,
    workerModel: DEFAULTS.workerModel,
    workerTools: null,
    cwd: process.cwd(),
    timeoutSec: DEFAULTS.timeoutSec,
    outDir: DEFAULTS.outDir,
    save: true,
    json: false,
    help: false,
  };
  for (let i = 2; i < argv.length; i++) {
    const v = argv[i];
    switch (v) {
      case '--task': a.task = argv[++i]; break;
      case '--task-file': a.taskFile = argv[++i]; break;
      case '--mock': a.mock = true; break;
      case '--max-workers': a.maxWorkers = parseInt(argv[++i], 10); break;
      case '--concurrency': a.concurrency = parseInt(argv[++i], 10); break;
      case '--orchestrator-model': a.orchestratorModel = argv[++i]; break;
      case '--worker-model': a.workerModel = argv[++i]; break;
      case '--worker-tools': a.workerTools = argv[++i]; break;
      case '--cwd': a.cwd = path.resolve(argv[++i]); break;
      case '--timeout': a.timeoutSec = parseInt(argv[++i], 10); break;
      case '--out-dir': a.outDir = argv[++i]; break;
      case '--no-save': a.save = false; break;
      case '--json': a.json = true; break;
      case '-h': case '--help': a.help = true; break;
      default:
        throw new Error(`Unknown flag: ${v}`);
    }
  }
  return a;
}

const HELP = `orchestrate-fable-sonnet.mjs — Fable plans, Sonnet workers execute, Fable reviews.

Usage:
  node scripts/orchestrate-fable-sonnet.mjs --task "<task>" [options]

Options:
  --task <str>              Task to orchestrate (required unless --task-file)
  --task-file <path>        Read task from a file
  --mock                    Offline deterministic backend ($0, no LLM calls)
  --max-workers <n>         Max subtasks Fable may create (default ${DEFAULTS.maxWorkers})
  --concurrency <n>         Max workers running at once (default ${DEFAULTS.concurrency})
  --orchestrator-model <m>  Plan + review model (default ${DEFAULTS.orchestratorModel})
  --worker-model <m>        Worker model (default ${DEFAULTS.workerModel})
  --worker-tools <csv>      --allowedTools for each worker (default: unset)
  --cwd <path>              Working dir for worker calls (default: cwd)
  --timeout <sec>           Per-phase/worker timeout (default ${DEFAULTS.timeoutSec})
  --out-dir <path>          Run-record dir (default ${DEFAULTS.outDir})
  --no-save                 Do not write a run record
  --json                    Print machine-readable run record to stdout
  -h, --help                Show this help

Exit codes: 0 ok · 1 phase failure · 2 config error
`;

// ---------------------------------------------------------------------------
// claude -p invocation
// ---------------------------------------------------------------------------
/**
 * Run one `claude -p` call and return a normalized result.
 * Uses --output-format json so we can capture cost + usage per call.
 */
function runClaude({ model, prompt, cwd, timeoutSec, allowedTools }) {
  return new Promise((resolve) => {
    const args = ['-p', prompt, '--model', model, '--output-format', 'json'];
    if (allowedTools) args.push('--allowedTools', allowedTools);

    let stdout = '';
    let stderr = '';
    let done = false;

    const child = spawn('claude', args, {
      cwd,
      stdio: ['ignore', 'pipe', 'pipe'],
    });

    const timer = setTimeout(() => {
      if (done) return;
      done = true;
      child.kill('SIGKILL');
      resolve({ ok: false, text: '', error: `timeout after ${timeoutSec}s`, costUsd: 0, usage: null, raw: null });
    }, timeoutSec * 1000);

    child.stdout.on('data', (d) => { stdout += d; });
    child.stderr.on('data', (d) => { stderr += d; });

    child.on('error', (err) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      resolve({ ok: false, text: '', error: `spawn failed: ${err.message}`, costUsd: 0, usage: null, raw: null });
    });

    child.on('close', (code) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      // `claude -p --output-format json` prints a single JSON object.
      let raw = null;
      try { raw = JSON.parse(stdout.trim()); } catch { /* fall through */ }
      if (raw && typeof raw === 'object') {
        const text = typeof raw.result === 'string' ? raw.result : stdout.trim();
        resolve({
          ok: raw.is_error !== true && code === 0,
          text,
          error: raw.is_error ? (raw.result || 'model reported error') : (code === 0 ? null : `exit ${code}: ${stderr.trim()}`),
          costUsd: Number(raw.total_cost_usd) || 0,
          usage: raw.usage || null,
          raw,
        });
      } else {
        // Non-JSON output (older CLI or a crash) — treat stdout as text.
        resolve({
          ok: code === 0 && stdout.trim().length > 0,
          text: stdout.trim(),
          error: code === 0 ? null : `exit ${code}: ${stderr.trim() || 'no output'}`,
          costUsd: 0,
          usage: null,
          raw: null,
        });
      }
    });
  });
}

// ---------------------------------------------------------------------------
// Mock backend — deterministic, offline, $0
// ---------------------------------------------------------------------------
function mockClaude({ model, prompt }) {
  // Plan calls carry the PLAN_MARKER; everything else is a worker/review.
  if (prompt.includes('__PLAN_REQUEST__')) {
    const subtasks = [
      { id: 'w1', title: 'Investigate current state', prompt: 'Survey the relevant code/context for the task.' },
      { id: 'w2', title: 'Design the change', prompt: 'Propose a concrete design/approach for the task.' },
      { id: 'w3', title: 'Draft the implementation', prompt: 'Produce the core implementation for the task.' },
    ];
    return Promise.resolve({
      ok: true,
      text: JSON.stringify({ plan_summary: `[mock ${model}] decomposed into ${subtasks.length} subtasks`, subtasks }),
      error: null, costUsd: 0, usage: { input_tokens: 0, output_tokens: 0 }, raw: { mock: true },
    });
  }
  if (prompt.includes('__REVIEW_REQUEST__')) {
    return Promise.resolve({
      ok: true,
      text: `[mock ${model} review] Synthesized worker output. No contradictions detected. Ready.`,
      error: null, costUsd: 0, usage: { input_tokens: 0, output_tokens: 0 }, raw: { mock: true },
    });
  }
  // worker
  const m = prompt.match(/__WORKER_ID__:(\w+)/);
  const id = m ? m[1] : 'w?';
  return Promise.resolve({
    ok: true,
    text: `[mock ${model} worker ${id}] completed its subtask.`,
    error: null, costUsd: 0, usage: { input_tokens: 0, output_tokens: 0 }, raw: { mock: true },
  });
}

// ---------------------------------------------------------------------------
// Pipeline phases
// ---------------------------------------------------------------------------
function extractPlanJson(text) {
  // Fable is asked for a JSON object; be defensive about surrounding prose or
  // ```json fences. Grab the first balanced {...} block and parse it.
  const fenced = text.match(/```(?:json)?\s*([\s\S]*?)```/);
  const candidate = fenced ? fenced[1] : text;
  const start = candidate.indexOf('{');
  if (start === -1) return null;
  let depth = 0;
  for (let i = start; i < candidate.length; i++) {
    if (candidate[i] === '{') depth++;
    else if (candidate[i] === '}') {
      depth--;
      if (depth === 0) {
        try { return JSON.parse(candidate.slice(start, i + 1)); }
        catch { return null; }
      }
    }
  }
  return null;
}

async function planPhase(task, opts, call) {
  const prompt = [
    '__PLAN_REQUEST__',
    'You are the ORCHESTRATOR in a tiered multi-agent system. You do NOT do the work',
    'yourself — you decompose it for a team of parallel worker agents (Sonnet 5).',
    '',
    `TASK:\n${task}`,
    '',
    `Break this into at most ${opts.maxWorkers} INDEPENDENT subtasks that can run in`,
    'parallel with no ordering dependencies between them. Each subtask prompt must be',
    'fully self-contained (a worker sees only its own prompt, not the others).',
    '',
    'Respond with ONLY a JSON object, no prose, in exactly this shape:',
    '{',
    '  "plan_summary": "one sentence describing the decomposition",',
    '  "subtasks": [',
    '    { "id": "w1", "title": "short title", "prompt": "self-contained instructions for this worker" }',
    '  ]',
    '}',
  ].join('\n');

  const res = await call({ model: opts.orchestratorModel, prompt, cwd: opts.cwd, timeoutSec: opts.timeoutSec });
  if (!res.ok) return { ok: false, error: res.error || 'plan phase failed', res, subtasks: [] };

  const parsed = extractPlanJson(res.text);
  if (!parsed || !Array.isArray(parsed.subtasks) || parsed.subtasks.length === 0) {
    return { ok: false, error: 'could not parse a valid subtask plan from orchestrator output', res, subtasks: [] };
  }
  const subtasks = parsed.subtasks
    .slice(0, opts.maxWorkers)
    .map((s, idx) => ({
      id: String(s.id || `w${idx + 1}`),
      title: String(s.title || `subtask ${idx + 1}`),
      prompt: String(s.prompt || '').trim(),
    }))
    .filter((s) => s.prompt.length > 0);

  if (subtasks.length === 0) {
    return { ok: false, error: 'plan contained no usable subtask prompts', res, subtasks: [] };
  }
  return { ok: true, planSummary: parsed.plan_summary || '', subtasks, res };
}

async function workPhase(task, subtasks, opts, call) {
  const results = new Array(subtasks.length);
  let cursor = 0;

  async function worker() {
    while (true) {
      const idx = cursor++;
      if (idx >= subtasks.length) return;
      const st = subtasks[idx];
      const prompt = [
        `__WORKER_ID__:${st.id}`,
        'You are a WORKER agent in a tiered multi-agent system. Complete ONLY your',
        'assigned subtask below and report your result concisely. Another agent will',
        'review and integrate your output with the other workers.',
        '',
        `OVERALL TASK (for context only):\n${task}`,
        '',
        `YOUR SUBTASK (${st.title}):\n${st.prompt}`,
      ].join('\n');
      const res = await call({
        model: opts.workerModel,
        prompt,
        cwd: opts.cwd,
        timeoutSec: opts.timeoutSec,
        allowedTools: opts.workerTools || undefined,
      });
      results[idx] = { ...st, ok: res.ok, output: res.text, error: res.error, costUsd: res.costUsd, usage: res.usage };
    }
  }

  const pool = Math.max(1, Math.min(opts.concurrency, subtasks.length));
  await Promise.all(Array.from({ length: pool }, worker));
  return results;
}

async function reviewPhase(task, planSummary, workerResults, opts, call) {
  const workerBlocks = workerResults.map((w) => (
    `### Worker ${w.id} — ${w.title} [${w.ok ? 'ok' : 'FAILED'}]\n` +
    (w.ok ? w.output : `(failed: ${w.error})`)
  )).join('\n\n');

  const prompt = [
    '__REVIEW_REQUEST__',
    'You are the ORCHESTRATOR doing FINAL REVIEW in a tiered multi-agent system.',
    'The workers below (Sonnet 5) each handled one subtask in parallel. Review their',
    'combined output critically, then produce the final deliverable for the user.',
    '',
    `ORIGINAL TASK:\n${task}`,
    '',
    planSummary ? `PLAN SUMMARY:\n${planSummary}\n` : '',
    'WORKER OUTPUTS:',
    workerBlocks,
    '',
    'In your review: (1) synthesize the worker output into a single coherent answer,',
    '(2) explicitly flag any gaps, contradictions, or failed subtasks and how you',
    'compensated, and (3) state whether the original task is fully satisfied.',
  ].join('\n');

  const res = await call({ model: opts.orchestratorModel, prompt, cwd: opts.cwd, timeoutSec: opts.timeoutSec });
  return { ok: res.ok, review: res.text, error: res.error, res };
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------
function fmtUsd(n) { return `$${(n || 0).toFixed(4)}`; }

async function main() {
  let opts;
  try {
    opts = parseArgs(process.argv);
  } catch (e) {
    console.error(`Error: ${e.message}\n`);
    process.stdout.write(HELP);
    process.exit(2);
  }
  if (opts.help) { process.stdout.write(HELP); process.exit(0); }

  if (opts.taskFile && !opts.task) {
    try { opts.task = readFileSync(opts.taskFile, 'utf8').trim(); }
    catch (e) { console.error(`Error: cannot read --task-file: ${e.message}`); process.exit(2); }
  }
  if (!opts.task) {
    console.error('Error: --task (or --task-file) is required.\n');
    process.stdout.write(HELP);
    process.exit(2);
  }
  if (!Number.isFinite(opts.maxWorkers) || opts.maxWorkers < 1) { console.error('Error: --max-workers must be >= 1'); process.exit(2); }
  if (!Number.isFinite(opts.concurrency) || opts.concurrency < 1) { console.error('Error: --concurrency must be >= 1'); process.exit(2); }

  const call = opts.mock ? mockClaude : runClaude;
  const startedAt = new Date();
  const log = (msg) => console.error(msg); // human progress on stderr; --json record on stdout

  log(`\n┌─ Fable→Sonnet→Fable orchestrator ${opts.mock ? '(MOCK)' : ''}`);
  log(`│  orchestrator: ${opts.orchestratorModel}   workers: ${opts.workerModel}`);
  log(`│  max-workers: ${opts.maxWorkers}   concurrency: ${opts.concurrency}   cwd: ${opts.cwd}`);
  log(`└─ task: ${opts.task.slice(0, 120)}${opts.task.length > 120 ? '…' : ''}\n`);

  // Phase 1 — PLAN (Fable)
  log('▸ Phase 1/3  PLAN   (Fable) — decomposing task…');
  const plan = await planPhase(opts.task, opts, call);
  if (!plan.ok) {
    log(`✗ plan phase failed: ${plan.error}`);
    finish({ opts, startedAt, ok: false, phase: 'plan', error: plan.error, plan, workers: [], review: null });
    process.exit(1);
  }
  log(`  ✓ ${plan.subtasks.length} subtask(s): ${plan.subtasks.map((s) => s.id + ':' + s.title).join('  ')}`);

  // Phase 2 — WORK (Sonnet, parallel)
  log(`\n▸ Phase 2/3  WORK   (Sonnet ×${plan.subtasks.length}, up to ${Math.min(opts.concurrency, plan.subtasks.length)} at once)…`);
  const workers = await workPhase(opts.task, plan.subtasks, opts, call);
  const okWorkers = workers.filter((w) => w.ok).length;
  for (const w of workers) log(`  ${w.ok ? '✓' : '✗'} ${w.id} ${w.title}${w.ok ? '' : ' — ' + w.error}`);
  if (okWorkers === 0) {
    log('✗ all workers failed — aborting before review.');
    finish({ opts, startedAt, ok: false, phase: 'work', error: 'all workers failed', plan, workers, review: null });
    process.exit(1);
  }

  // Phase 3 — REVIEW (Fable)
  log(`\n▸ Phase 3/3  REVIEW (Fable) — synthesizing ${okWorkers}/${workers.length} worker result(s)…`);
  const review = await reviewPhase(opts.task, plan.planSummary, workers, opts, call);
  if (!review.ok) {
    log(`✗ review phase failed: ${review.error}`);
    finish({ opts, startedAt, ok: false, phase: 'review', error: review.error, plan, workers, review });
    process.exit(1);
  }
  log('  ✓ review complete\n');

  finish({ opts, startedAt, ok: true, phase: 'done', error: null, plan, workers, review });
  process.exit(0);
}

function finish({ opts, startedAt, ok, phase, error, plan, workers, review }) {
  const endedAt = new Date();
  const costUsd =
    (plan?.res?.costUsd || 0) +
    workers.reduce((s, w) => s + (w.costUsd || 0), 0) +
    (review?.res?.costUsd || 0);

  const record = {
    tool: 'orchestrate-fable-sonnet',
    ok,
    stoppedAtPhase: phase,
    error,
    mock: opts.mock,
    models: { orchestrator: opts.orchestratorModel, worker: opts.workerModel },
    task: opts.task,
    startedAt: startedAt.toISOString(),
    endedAt: endedAt.toISOString(),
    durationMs: endedAt - startedAt,
    totalCostUsd: Number(costUsd.toFixed(6)),
    plan: plan ? { summary: plan.planSummary, subtasks: plan.subtasks } : null,
    workers: workers.map((w) => ({ id: w.id, title: w.title, ok: w.ok, error: w.error, costUsd: w.costUsd, output: w.output })),
    review: review ? { ok: review.ok, text: review.review, error: review.error } : null,
  };

  // Human summary → stderr; the final answer → stdout (so it can be piped).
  console.error('─'.repeat(60));
  console.error(`result: ${ok ? 'OK' : 'FAILED (' + phase + ')'}   cost: ${fmtUsd(costUsd)}   time: ${((endedAt - startedAt) / 1000).toFixed(1)}s`);
  console.error('─'.repeat(60));

  if (opts.save) {
    try {
      mkdirSync(opts.outDir, { recursive: true });
      const stamp = startedAt.toISOString().replace(/[:.]/g, '-');
      const file = path.join(opts.outDir, `run-${stamp}.json`);
      writeFileSync(file, JSON.stringify(record, null, 2));
      console.error(`run record: ${file}`);
    } catch (e) {
      console.error(`(warning: could not write run record: ${e.message})`);
    }
  }

  if (opts.json) {
    process.stdout.write(JSON.stringify(record, null, 2) + '\n');
  } else if (ok) {
    process.stdout.write((review?.review || '') + '\n');
  }
}

// entrypoint guard
if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main().catch((e) => { console.error(`fatal: ${e.stack || e.message}`); process.exit(1); });
}

export { parseArgs, extractPlanJson, planPhase, workPhase, reviewPhase };
