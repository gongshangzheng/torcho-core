import * as fs from 'node:fs';
import { pathToFileURL } from 'node:url';

function bridgeError(kind, message) {
  const error = new Error(message);
  error.kind = kind;
  return error;
}

async function main() {
  const argv = process.argv.slice(1);
  const [modulePath, action, checkout, automationId] = argv[0]?.endsWith('tspec_automation_bridge.mjs') ? argv.slice(1) : argv;
  if (!modulePath || !action || !checkout) {
    throw bridgeError('automation_invalid', 'internal automation bridge requires a module, action, and checkout');
  }
  if (!fs.existsSync(modulePath)) {
    throw bridgeError('automation_unavailable', `tspec automation module is missing: ${modulePath}`);
  }
  const automation = await import(pathToFileURL(modulePath).href);
  const missingExports = ['listAutomations', 'loadAutomation'].filter(
    (name) => typeof automation?.[name] !== 'function'
  );
  if (missingExports.length > 0) {
    throw bridgeError(
      'automation_unavailable',
      `tspec automation module ${modulePath} is missing required export(s): ${missingExports.join(', ')}`
    );
  }
  if (action === 'list') {
    const result = await automation.listAutomations(checkout);
    process.stdout.write(JSON.stringify(result));
    return;
  }
  if (action === 'show') {
    if (!automationId) {
      throw bridgeError('automation_invalid', 'internal automation bridge requires an automation id for show');
    }
    const result = await automation.loadAutomation(checkout, automationId);
    process.stdout.write(JSON.stringify(result));
    return;
  }
  throw bridgeError('automation_invalid', `unknown automation bridge action: ${action}`);
}

main().catch((error) => {
  const kind = typeof error?.kind === 'string' ? error.kind : 'automation_invalid';
  const message = error instanceof Error ? error.message : String(error);
  process.stderr.write(JSON.stringify({ error: { kind, message } }));
  process.exitCode = 1;
});
