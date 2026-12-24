import { createHash } from 'node:crypto';
import { readdirSync } from 'node:fs';
import { dirname, join, relative, resolve, sep } from 'node:path';
import { createJiti } from 'jiti';
import type { default as TypeScript } from 'typescript';
import { checked, inside, readText, resourceName, stateScope, stat } from './paths.ts';
import type { Workflow } from './types.ts';

// Pi 1.10's interactive built-ins, plus names owned by this extension.
const reserved = new Set(('workflow resources settings model tree thinking scoped-models export import share bug copy ' +
  'name session changelog hotkeys fork clone trust login logout new compact resume reload quit').split(' '));

export type LocalDefinition = { root: string; sharedResources: string; privateResources: string; fingerprint(): string };
const sources = new WeakMap<Workflow, LocalDefinition>();
export const localDefinition = (workflow: Workflow) => sources.get(workflow);

async function load(ts: typeof TypeScript, root: string, entry: string, name: string, privateRoot: string): Promise<Workflow> {
  const boundary = dirname(entry);
  const files = new Map<string, string>();
  const read = (file: string) => readText(root, file, 256 * 1024);
  const digest = (content: string) => createHash('sha256').update(content).digest('hex');
  function record(file: string) {
    if (files.has(file)) return;
    if (files.size === 64) throw new Error('Too many workflow modules');
    const text = read(file);
    files.set(file, digest(text));
    const source = ts.createSourceFile(file, text, ts.ScriptTarget.Latest);
    function check(specifier: TypeScript.Node | undefined) {
      if (!specifier || !ts.isStringLiteralLike(specifier)) throw new Error('Expected a literal workflow import');
      const target = specifier.text;
      if (target.startsWith('node:')) return;
      if (!/^\.\.?\//.test(target) || !/\.m?ts$/.test(target)) throw new Error('Expected a relative .ts module: ' + target);
      const dependency = resolve(dirname(file), target);
      if (inside(boundary, dependency).split(sep).some(part =>
        part.startsWith('.') || part === 'node_modules' || stateScope.test(part))) {
        throw new Error('Untrusted workflow import: ' + target);
      }
      record(dependency);
    }
    function onlyTypes(bindings: readonly { isTypeOnly: boolean }[]) {
      return bindings.length > 0 && bindings.every(element => element.isTypeOnly);
    }
    function visit(node: TypeScript.Node) {
      if (ts.isImportDeclaration(node)) {
        const clause = node.importClause;
        if (clause?.isTypeOnly || (!clause?.name && clause?.namedBindings &&
          ts.isNamedImports(clause.namedBindings) && onlyTypes(clause.namedBindings.elements))) return;
        check(node.moduleSpecifier);
      } else if (ts.isExportDeclaration(node) && node.moduleSpecifier) {
        if (node.isTypeOnly || (node.exportClause && ts.isNamedExports(node.exportClause) && onlyTypes(node.exportClause.elements))) return;
        check(node.moduleSpecifier);
      } else if (ts.isImportEqualsDeclaration(node) && !node.isTypeOnly && ts.isExternalModuleReference(node.moduleReference)) {
        check(node.moduleReference.expression);
      } else if (ts.isCallExpression(node) && (node.expression.kind === ts.SyntaxKind.ImportKeyword ||
        (ts.isIdentifier(node.expression) && node.expression.text === 'require'))) {
        check(node.arguments[0]);
      }
      ts.forEachChild(node, visit);
    }
    visit(source);
  }
  // Preflight module references before handing them to the same TS loader Pi uses.
  // Workflow code is trusted; this does not sandbox deliberate dynamic I/O.
  record(entry);
  const jiti = createJiti(import.meta.url, { moduleCache: false, fsCache: false, tryNative: false, interopDefault: false });
  const flow = await jiti.import<Workflow>(entry, { default: true });
  if (!flow || typeof flow !== 'object' || flow.name !== name ||
    !Number.isSafeInteger(flow.version) || flow.version < 1 || typeof flow.run !== 'function') {
    throw new Error('Expected a default Workflow named ' + name + ' with a positive version and run(ctx)');
  }
  const local: LocalDefinition = {
    root, sharedResources: join(root, 'resources'), privateResources: join(privateRoot, 'resources'),
    fingerprint() {
      const hash = createHash('sha256');
      for (const [file, expected] of [...files].sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)) {
        if (digest(read(file)) !== expected) throw new Error('Workflow source changed; reload Pi: ' + relative(root, file));
        hash.update(JSON.stringify([relative(root, file), expected]));
      }
      return hash.digest('hex');
    }
  };
  local.fingerprint();
  sources.set(flow, local);
  return flow;
}

/** Only the user agent dir is scanned, never cwd, project configuration or the legacy state tree. */
export async function discover(agentDir: string, existing: readonly Workflow[]) {
  const parent = resolve(agentDir);
  const root = join(parent, 'workflows');
  const workflows: Workflow[] = [];
  const diagnostics: string[] = [];
  const candidates = new Map<string, { entry: string; privateRoot: string; linked: boolean }[]>();
  try {
    if (!checked(dirname(parent), root, 'directory', true)) return { workflows, diagnostics };
    for (const dirent of readdirSync(root, { withFileTypes: true })) {
      const flat = dirent.name.endsWith('.ts');
      const name = flat ? dirent.name.slice(0, -3) : dirent.name;
      if (!resourceName.test(name) || stateScope.test(name)) continue;
      if (!flat && !dirent.isDirectory() && !dirent.isSymbolicLink()) continue;
      const privateRoot = join(root, name);
      const entry = flat ? join(root, dirent.name) : join(privateRoot, 'workflow.ts');
      try {
        const info = dirent.isSymbolicLink() ? undefined : stat(entry);
        if (!dirent.isSymbolicLink() && !info) continue;
        const list = candidates.get(name) ?? [];
        list.push({ entry, privateRoot, linked: dirent.isSymbolicLink() || info?.isSymbolicLink() === true });
        candidates.set(name, list);
      } catch (error) { diagnostics.push(name + ': ' + String(error).slice(0, 1000)); }
    }
  } catch (error) {
    diagnostics.push('Discovery: ' + String(error));
    return { workflows, diagnostics };
  }
  for (const [name, list] of [...candidates].sort(([a], [b]) => a.localeCompare(b))) {
    const [candidate] = list;
    try {
      if (list.length !== 1 || reserved.has(name) || existing.some(flow => flow.name === name)) {
        throw new Error('Duplicate or reserved workflow name');
      }
      if (candidate.linked) throw new Error('Symlink denied');
      const { default: ts } = await import('typescript');
      workflows.push(await load(ts, root, candidate.entry, name, candidate.privateRoot));
    } catch (error) { diagnostics.push(name + ': ' + String(error).slice(0, 1000)); }
  }
  return { workflows, diagnostics };
}
