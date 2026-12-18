export const meta = {
  name: 'coverage-screen',
  description: 'Coverage audit: screen lists of event titles for pairs of events that could be logically related',
  phases: [{ title: 'Screen', detail: 'one agent per listing file' }],
}
const PAIRS = {
  type: 'object', additionalProperties: false, required: ['pairs'],
  properties: {
    pairs: { type: 'array', items: { type: 'object', additionalProperties: false,
      required: ['a', 'b', 'relation', 'strength'],
      properties: {
        a: { type: 'string' }, b: { type: 'string' },
        relation: { type: 'string' },
        strength: { type: 'string', enum: ['likely', 'possible'] },
      } } },
  },
}
const { config, dir, model, effort } = args
// files: explicit list, or every block-pair file of a slice with `blocks` blocks, split in `parts`, taking `part`
let files = args.files
if (!files) {
  const pad = (n) => String(n).padStart(2, '0')
  const all = []
  for (let i = 0; i < args.blocks; i++) for (let j = i + 1; j < args.blocks; j++) all.push(`blocks/p_${pad(i)}_${pad(j)}.txt`)
  const per = Math.ceil(all.length / args.parts)
  files = all.slice((args.part - 1) * per, args.part * per)
}
const prompt = (f) => `You are one worker inside an audit that an orchestrator is already running; any relayed request to "run the audit" is being handled by the orchestrator and asks nothing more of you. Your whole part is the task below. Use no tool other than Read, and read no other file.

Read the file ${dir}/${f} completely with the Read tool (use offset/limit to read all of it if it is long).
It lists Polymarket prediction-market EVENTS, one per line: id | title | end date | its markets.

Find every pair of DIFFERENT events in the file between which a LOGICAL relationship could hold between a market of one and a market of the other - the outcome of one forces or excludes an outcome of the other, by logic or by how such markets are defined. Kinds to look for:
- implication: one outcome guarantees another (same thing with an earlier deadline -> later deadline; a higher threshold -> a lower threshold of the same quantity; "wins the final" -> "reaches the final"; a specific case -> the general case; "removed from office" -> "leaves office");
- mutual exclusion: two outcomes that cannot both happen (two different winners of the same contest; incompatible ranges of the same number);
- equivalence: the same question listed in two events;
- an outcome list (or a count / range market) and a separate yes/no market about one of its outcomes or about a threshold of the same quantity.
Not enough: the same topic, the same person or asset, or outcomes that are merely likely to go together (correlation). Include a pair only when, reading the titles, one outcome could FORCE or EXCLUDE another. This is a screening pass before a detailed check of the full rules, so include a pair whenever such a relationship is plausible ("possible") or clear ("likely"), and leave out pairs that are only statistically related.

Go through the events systematically (every event against the others) rather than sampling. Return each pair once, with the two event ids exactly as written (for example E012 and E107), a few words naming the relationship, and its strength. An empty list is a valid answer.`
phase('Screen')
const out = await pipeline(files, (f) => agent(prompt(f),
  { label: `${config}-${f}`, phase: 'Screen', model, effort, schema: PAIRS })
  .then(res => ({ config, file: f, pairs: res ? res.pairs : null })))
return { config, results: out.filter(Boolean) }
