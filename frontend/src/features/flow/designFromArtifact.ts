// Modified for the I2Tunimib SemTx integration.
import { apiFetch } from '@/lib/apiFetch';
import { INLUMEN_API_URL } from '@/config/api';
import type { LLMRequestConfig } from '@/features/chat/chatbotService';

/** A design that the backend built from a deployment artifact or from code. */
export type ArtifactDesign = {
  kind: 'inlumen-bundle' | 'argo-workflow' | 'code-zip' | 'semt-python';
  project: unknown;
  notes: string[];
  step_count: number;
  connection_count: number;
  /** For a ZIP of code: the input file of the ZIP that belongs to each Source. */
  source_files?: SourceFile[];
  /** For a bundle: the secret parameters of each step. A bundle holds their names, never their values. */
  secrets_to_enter?: SecretsToEnter[];
};

export type SourceFile = { node_id: string; label: string; path: string };
export type SecretsToEnter = { node_id: string; label: string; names: string[] };

type ImportedNode = { id: string; data?: Record<string, unknown> };

/**
 * Declares the secret parameters of a bundle on its imported steps, with
 * empty values. Project JSON has no field for them, so without this a secret
 * whose name does not look sensitive would become a plain parameter.
 */
export function withSecretsToEnter<T extends ImportedNode>(nodes: T[], secrets: SecretsToEnter[] = []): T[] {
  const byNode = new Map(secrets.map((item) => [String(item.node_id), item.names.map(String)]));
  return nodes.map((node) => {
    const names = byNode.get(String(node.id));
    if (!names || names.length === 0) return node;
    const data = node.data ?? {};
    const param = { ...((data.param as Record<string, unknown> | undefined) ?? {}) };
    for (const name of names) param[name] = '';
    const declared = Array.isArray(data.secret_params) ? data.secret_params.map(String) : [];
    return { ...node, data: { ...data, param, secret_params: Array.from(new Set([...declared, ...names])) } };
  });
}

/** One sentence for the import message, or '' when no step needs a secret. */
export function secretsToEnterMessage(secrets: SecretsToEnter[] = []): string {
  const steps = secrets.filter((item) => item.names.length > 0);
  if (steps.length === 0) return '';
  return ` Enter the secret parameters again before a run: ${steps.map((item) => `${item.label} (${item.names.join(', ')})`).join('; ')}.`;
}

/** A ZIP of code: nothing is built until the user agrees to send these files to the model. */
export type CodeZipConsentRequest = {
  kind: 'code-zip';
  needs_model: true;
  name: string;
  files_to_send: Array<{ path: string; part: string; chars: number }>;
  files_not_sent: Array<{ path: string; size_bytes: number }>;
  total_chars: number;
};

export type ArtifactAnswer = ArtifactDesign | CodeZipConsentRequest;

export const IMPORT_ACCEPT = '.json,.zip,.yaml,.yml,.py';

const BUNDLE_SCHEMA_PREFIX = 'inlumen.deployment-bundle@';

/** True for a parsed JSON file that is a bundle manifest or an Argo workflow, not Project JSON. */
export function isArtifactJson(value: unknown): boolean {
  if (!value || typeof value !== 'object') return false;
  const candidate = value as { schema_version?: unknown; kind?: unknown; apiVersion?: unknown };
  return String(candidate.schema_version || '').startsWith(BUNDLE_SCHEMA_PREFIX)
    || String(candidate.apiVersion || '').startsWith('argoproj.io/');
}

/** True when the file must go to the backend: a ZIP, YAML or SemT Python file. */
export function isArtifactFile(file: { name: string }): boolean {
  return /\.(zip|ya?ml|py)$/i.test(file.name);
}

export function artifactKindLabel(kind: ArtifactDesign['kind']): string {
  if (kind === 'semt-python') return 'SemT Python';
  if (kind === 'inlumen-bundle') return 'inLUMEN bundle';
  return kind === 'argo-workflow' ? 'Argo workflow' : 'code';
}

export function needsModelConsent(answer: ArtifactAnswer): answer is CodeZipConsentRequest {
  return (answer as CodeZipConsentRequest).needs_model === true;
}

type DesignOptions = { consent?: boolean; llmConfig?: LLMRequestConfig };

export async function designFromArtifact(file: File, options: DesignOptions = {}): Promise<ArtifactAnswer> {
  if (file.size >= 50 * 1024 * 1024) throw new Error('The file must be smaller than 50 MB');
  const body = new FormData();
  body.append('file', file);
  if (options.consent) {
    body.append('consent', 'true');
    body.append('llm_config', JSON.stringify(options.llmConfig ?? null));
  }
  const response = await apiFetch(`${INLUMEN_API_URL}/api/pipeline/design-from-artifact`, { method: 'POST', body });
  const result = await response.json().catch(() => ({}));
  if (!response.ok) {
    const details = typeof result.details === 'string' ? result.details : '';
    throw new Error(details || result.error || 'This file cannot be turned into a design');
  }
  return result as ArtifactAnswer;
}
