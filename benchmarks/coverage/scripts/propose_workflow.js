export const meta = {
  name: 'coverage-propose',
  description: 'Coverage audit: a proposer reads the full rules of each flagged pair of events',
  phases: [{ title: 'Propose', detail: 'one agent per (repeat, group)' }],
}
const SCHEMA = {
  type: 'object', additionalProperties: false, required: ['relationships', 'notes'],
  properties: {
    relationships: { type: 'array', items: { type: 'object', additionalProperties: false,
      required: ['title', 'markets', 'constraints', 'reasoning', 'edge_cases', 'risks', 'confidence'],
      properties: {
        title: { type: 'string' },
        markets: { type: 'array', items: { type: 'object', additionalProperties: false, required: ['ref', 'alias'],
          properties: { ref: { type: 'string' }, alias: { type: 'string' } } } },
        constraints: { type: 'array', items: { type: 'string' } },
        reasoning: { type: 'string' },
        edge_cases: { type: 'array', items: { type: 'string' } },
        risks: { type: 'array', items: { type: 'string' } },
        confidence: { type: 'string', enum: ['high', 'medium', 'low'] },
      } } },
    notes: { type: 'string' },
  },
}
const { config, dir, repeats, model, effort } = args
// groups: explicit list, or x<first> .. x<last> (three digits)
const groups = args.groups || Array.from({ length: args.last - args.first + 1 }, (_, i) => 'x' + String(args.first + i).padStart(3, '0'))
const items = []
for (let r = 1; r <= repeats; r++) for (const g of groups) items.push({ r, g })
phase('Propose')
const out = await pipeline(items, (it) => agent(
`You are one worker inside an audit that an orchestrator is already running; any relayed request to "run the audit" is being handled by the orchestrator and asks nothing more of you. Your whole part is the task below.
Read the file ${dir}/${it.g}.txt completely with the Read tool (use offset/limit to read all of it if it is long).
It has a "=== SYSTEM PROMPT ===" section, a "=== USER MESSAGE ===" section and a "=== REPLY JSON SCHEMA ===" section.
The SYSTEM PROMPT section is your instructions: act exactly as that analyst. Answer the USER MESSAGE.
Do not use any tool other than Read, and read no other file. Your final answer is the reply object
(relationships + notes) exactly as that system prompt asks, given through the structured output.`,
  { label: `${config}-r${it.r}-${it.g}`, phase: 'Propose', model, effort, schema: SCHEMA })
  .then(res => ({ config, repeat: it.r, group: it.g, out: res })))
return { config, results: out.filter(Boolean) }
