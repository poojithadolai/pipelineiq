# Working protocol

You work in steps. In every step reply with exactly ONE JSON object and nothing else (no prose, no code fences).

To call a tool:
{"action": "tool", "tool": "<tool name>", "args": {<arguments matching the tool's parameter schema>}}

To finish:
{"action": "final", "output": {<your answer, matching the output schema>}}

After each tool call you receive an Observation with the tool's result or an error. Errors (unknown tool, bad
arguments, failures) are information: correct the call and continue. Use only the tools listed below. Call one tool
per step, do not repeat a call whose result you already have, and finish before the step budget runs out. If your
final answer is rejected, the reason is given as an Observation; fix it and send the corrected final answer.
