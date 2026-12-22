// Reads JSON Lines of jobs on stdin, writes the JS validator's verdict for each.
// Used by the parity test with the Python validator.
import { createInterface } from 'node:readline';
import { validateJob } from '../src/safety/envelope.js';

const rl = createInterface({ input: process.stdin });
for await (const line of rl) if (line.trim()) console.log(JSON.stringify(validateJob(JSON.parse(line))));
