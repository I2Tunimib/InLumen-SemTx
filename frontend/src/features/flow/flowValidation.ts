// Modified for the I2Tunimib SemTx integration.
/**
 * Client-side validation of a pipeline graph (React Flow nodes and edges).
 * Reports configuration, port, implementation and graph issues per node and edge.
 * Pure functions: does not call the API, does not render and does not change the graph.
 */
import type { Edge, Node } from "reactflow";

import {
  getStepTypeLabel,
  getNodeFileName,
  getNodeFileRole,
  normalizeImplementationKind,
  normalizeNodePorts,
  normalizeType,
  type NodeFileReference,
} from "@/features/nodes/nodeSchema";
import { findTemplateForType } from "@/features/nodes/templateCatalog";
import { normalizeSubpipelineInterface, reusablePipelineNestingError, SUBPIPELINE_DEPTH_ERROR } from "@/features/flow/subpipeline";
import { taskImplementationMigrationError } from "@/features/nodes/propertyPanelPolicy";
import { checkConnection, effectivePortType, inferOutputTypes } from "@/features/flow/portTypes";
import { mapScopes } from "@/features/flow/mapScope";
import { isPluginTemplate } from "@/features/plugins/pluginTemplates";

/** Area a validation issue belongs to; used to group issues in the UI. */
export type ValidationCategory =
  | "configuration"
  | "ports"
  | "implementation"
  | "graph";

/** One problem found in the graph. Carries a node id, an edge id, both or neither (graph-level). */
export type ValidationIssue = {
  severity: "error" | "warning";
  category: ValidationCategory;
  code: string;
  message: string;
  nodeId?: string;
  edgeId?: string;
};

/**
 * Result of validateGraph. `valid` is false when any issue has severity "error".
 * `byNode` indexes the issues that carry a node id; edge-only issues appear only in `issues`.
 */
export type GraphValidationReport = {
  valid: boolean;
  issues: ValidationIssue[];
  byNode: Record<string, ValidationIssue[]>;
};

/** "draft" lowers missing wiring to warnings while the user edits; "complete" treats it as errors. */
export type GraphValidationMode = "draft" | "complete";

/** Display name (`label`) and kind description (`context`) of what an issue refers to. */
export type ValidationIssueSubject = {
  label: string;
  context: string;
};

const objectValue = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : {};

const validationNodeSubject = (node: Node): ValidationIssueSubject => {
  const data = objectValue(node.data);
  const kind = normalizeType(data.type);
  const kindLabel = getStepTypeLabel(kind);
  const label = String(data.label || "").trim() || `Untitled ${kindLabel}`;
  const template = String(objectValue(data.template).name || data.template_label || "").trim();
  return {
    label,
    context: kind === "flow" && template && (template || "").toLowerCase() !== kindLabel.toLowerCase()
      ? `${kindLabel} · ${template}`
      : kindLabel,
  };
};

/**
 * Resolves the node or connection an issue refers to, for display.
 * Falls back to the raw node id, then to "Pipeline" for graph-level issues.
 */
export const getValidationIssueSubject = (
  issue: ValidationIssue,
  nodes: Node[],
  edges: Edge[],
): ValidationIssueSubject => {
  const node = issue.nodeId
    ? nodes.find((candidate) => String(candidate.id) === String(issue.nodeId))
    : undefined;
  if (node) return validationNodeSubject(node);

  const edge = issue.edgeId
    ? edges.find((candidate) => String(candidate.id || "") === String(issue.edgeId))
    : undefined;
  if (edge) {
    const source = nodes.find((candidate) => String(candidate.id) === String(edge.source));
    const target = nodes.find((candidate) => String(candidate.id) === String(edge.target));
    const sourceLabel = source ? validationNodeSubject(source).label : String(edge.source || "Unknown node");
    const targetLabel = target ? validationNodeSubject(target).label : String(edge.target || "Unknown node");
    return { label: `${sourceLabel} → ${targetLabel}`, context: "Connection" };
  }

  if (issue.nodeId) return { label: `Node ${issue.nodeId}`, context: "Component" };
  return { label: "Pipeline", context: "Graph" };
};

const portTypesCompatible = (source: string, target: string) =>
  checkConnection(source, target)?.severity !== "error";

type PortConnection = { edgeId: string; source: string; sourcePort: string; target: string; targetPort: string };

/** Condition outputs every path into this connection passes through. */
const conditionBranches = (start: PortConnection, connections: PortConnection[], nodeById: Map<string, Node>) => {
  const branches = new Map<string, Set<string>>();
  const pending = [start];
  const seen = new Set<PortConnection>();
  while (pending.length) {
    const current = pending.pop()!;
    if (seen.has(current)) continue;
    seen.add(current);
    const template = String(objectValue(nodeById.get(current.source)?.data).template_label || "").trim().toLowerCase();
    if (template === "condition") {
      if (!branches.has(current.source)) branches.set(current.source, new Set());
      branches.get(current.source)!.add(current.sourcePort);
    }
    pending.push(...connections.filter((item) => item.target === current.source));
  }
  return branches;
};

const mutuallyExclusive = (left: Map<string, Set<string>>, right: Map<string, Set<string>>) =>
  [...left.entries()].some(([condition, ports]) => {
    const other = right.get(condition);
    return Boolean(other) && ports.size === 1 && other!.size === 1 && [...ports][0] !== [...other!][0];
  });

/**
 * One producer per input port: a join declares one named input per branch.
 * Alternative Condition branches may rejoin one port (only one delivers data).
 * Mirrors inlumen.contracts.pipeline_graph_validation
 * (packages/agents/src/inlumen/contracts/pipeline_graph_validation.py).
 */
const sharedInputPortIssues = (connections: PortConnection[], nodeById: Map<string, Node>): ValidationIssue[] => {
  const byPort = new Map<string, PortConnection[]>();
  connections.forEach((item) => {
    const key = `${item.target}\u0000${item.targetPort}`;
    byPort.set(key, [...(byPort.get(key) || []), item]);
  });
  return [...byPort.values()].flatMap((producers) => {
    if (producers.length < 2) return [];
    const branches = producers.map((item) => conditionBranches(item, connections, nodeById));
    const exclusive = branches.every((left, i) => branches.slice(i + 1).every((right) => mutuallyExclusive(left, right)));
    if (exclusive) return [];
    const labels = producers
      .map((item) => `“${String(objectValue(nodeById.get(item.source)?.data).label || item.source)}”`)
      .join(", ");
    const last = producers[producers.length - 1];
    return [{
      severity: "error" as const,
      category: "ports" as const,
      code: "shared-input-port",
      nodeId: last.target,
      edgeId: last.edgeId,
      message: `Input “${last.targetPort}” receives ${producers.length} parallel branches (${labels}). `
        + "Give this step one named input per branch so each branch has its own port.",
    }];
  });
};

const FLOW_EXPRESSION_PATTERN = /^value(?:(?:\.[A-Za-z_][A-Za-z0-9_]*)|(?:\[(?:\d+|"[^"]+"|'[^']+')\]))*(?:\s*(?:==|!=|>=|<=|>|<)\s*(?:"[^"]*"|'[^']*'|-?\d+(?:\.\d+)?|true|false|null))?$/;
const FILE_SOURCE_TEMPLATES = new Set(["file", "folder", "user upload"]);

/**
 * Validates every node and edge of a pipeline graph.
 * `mode: "draft"` turns wiring errors into warnings; `requireRuntime: false` turns missing
 * runtime inputs (files, code, required parameters) into warnings. `reusable: true` means the
 * graph is itself a reusable pipeline, so any subpipeline node in it exceeds the nesting limit.
 */
export const validateGraph = (
  nodes: Node[],
  edges: Edge[],
  options: { mode?: GraphValidationMode; requireRuntime?: boolean; reusable?: boolean } = {},
): GraphValidationReport => {
  const issues: ValidationIssue[] = [];
  const wiringSeverity: ValidationIssue["severity"] = options.mode === "draft" ? "warning" : "error";
  const runtimeSeverity: ValidationIssue["severity"] = options.requireRuntime === false
    ? "warning"
    : wiringSeverity;
  const nodeById = new Map(nodes.map((node) => [String(node.id), node]));
  const portsByNode = new Map(nodes.map((node) => {
    const kind = normalizeType(node.data?.type);
    return [String(node.id), normalizeNodePorts(node.data?.ports, kind)] as const;
  }));
  const inferredOutputs = new Map(nodes.map((node) => [
    String(node.id),
    inferOutputTypes(
      normalizeType(node.data?.type),
      objectValue(node.data),
      portsByNode.get(String(node.id))!.outputs.map((port) => port.id),
    ),
  ] as const));
  const add = (issue: ValidationIssue) => issues.push(issue);

  nodes.forEach((node) => {
    const nodeId = String(node.id);
    const data = objectValue(node.data);
    const kind = normalizeType(data.type);
    const ports = portsByNode.get(nodeId)!;
    const parameters = objectValue(data.param || data.parameters);
    const templateName = String(objectValue(data.template).name || data.template_label || "");
    const template = findTemplateForType(kind, templateName);
    const requiredParameterNames = new Set(template?.requiredParameters || []);
    // Connector configuration is part of a Source/Destination's boundary
    // contract.  Tasks validate their implementation separately, while Flow
    // validates both its behavior parameters and their values.
    const validatesRequiredParameters = ["flow", "source", "destination"].includes(kind);

    if (kind === "source" && FILE_SOURCE_TEMPLATES.has(templateName.trim().toLowerCase())) {
      const hasInputFile = Array.isArray(data.files) && data.files.some((file) =>
        getNodeFileRole(file as NodeFileReference) === "data"
        && Boolean(getNodeFileName(file as NodeFileReference))
      );
      if (!hasInputFile) add({
        severity: runtimeSeverity,
        category: "configuration",
        code: "missing-source-input-file",
        nodeId,
        message: "This Source requires an input file. Upload it in the Input Files section.",
      });
    }

    ports.inputs.filter((port) => port.required).forEach((port) => {
      const connected = edges.some((edge) =>
        String(edge.target) === nodeId && String(edge.targetHandle || "") === port.id
      );
      if (!connected) add({
        severity: wiringSeverity,
        category: "ports",
        code: "missing-required-input",
        nodeId,
        message: `Required input “${port.name}” is not connected.`,
      });
    });

    if (kind !== "destination" && ports.outputs.length === 0) add({
      severity: "error",
      category: "ports",
      code: "missing-output",
      nodeId,
      message: "The component does not define an output port.",
    });

    Object.entries(parameters).forEach(([name, value]) => {
      // Empty optional fields are allowed for connectors (for example an
      // optional object prefix). Flow behavior fields remain strict because
      // an empty value would make the behavior ambiguous.
      if (kind !== "flow") return;
      if (!requiredParameterNames.has(name) && (value == null || (typeof value === "string" && !value.trim()))) add({
        severity: "error",
        category: "configuration",
        code: "missing-parameter-value",
        nodeId,
        message: `Parameter “${name}” has no value.`,
      });
    });
    (template?.requiredParameters || []).forEach((name) => {
      if (!validatesRequiredParameters) return;
      if (!(name in parameters) || parameters[name] == null || String(parameters[name]).trim() === "") add({
        severity: runtimeSeverity,
        category: "configuration",
        code: "missing-required-parameter",
        nodeId,
        message: `Template “${template?.label || templateName}” requires parameter “${name}”.`,
      });
    });

    if (kind === "flow") {
      if (!template || templateName === "Flow") add({
        severity: "error",
        category: "configuration",
        code: "missing-flow-behavior",
        nodeId,
        message: "Choose a Flow behavior: Condition, Parallel Map, or Collect.",
      });

      if (
        templateName === "Condition"
        && String(parameters.expression || "").trim()
        && !FLOW_EXPRESSION_PATTERN.test(String(parameters.expression).trim())
      ) add({
        severity: "error",
        category: "configuration",
        code: "invalid-flow-expression",
        nodeId,
        message: "Condition expressions must compare value (or value.field) with a literal.",
      });

      ports.outputs.filter((port) => port.required).forEach((port) => {
        const connected = edges.some((edge) =>
          String(edge.source) === nodeId && String(edge.sourceHandle || "") === port.id
        );
        if (!connected) add({
          severity: wiringSeverity,
          category: "ports",
          code: "missing-required-flow-output",
          nodeId,
          message: `Required Flow output “${port.name}” is not connected.`,
        });
      });

      if (templateName === "Parallel Map") {
        const concurrency = Number(parameters.max_concurrency);
        if (!Number.isInteger(concurrency) || concurrency < 1) add({
          severity: parameters.max_concurrency == null || parameters.max_concurrency === ""
            ? runtimeSeverity
            : "error",
          category: "configuration",
          code: "invalid-flow-concurrency",
          nodeId,
          message: "Parallel Map maximum concurrency must be a positive whole number.",
        });
        if (!["stop", "continue"].includes(String(parameters.failure_policy || ""))) add({
          severity: parameters.failure_policy == null || parameters.failure_policy === ""
            ? runtimeSeverity
            : "error",
          category: "configuration",
          code: "invalid-flow-failure-policy",
          nodeId,
          message: "Parallel Map requires a valid item failure policy.",
        });
      }
    }

    if (kind === "task" && !isPluginTemplate(templateName)) {
      const implementation = objectValue(data.implementation);
      const kindValue = normalizeImplementationKind(implementation.kind);
      const migrationError = taskImplementationMigrationError(implementation);
      const codeFiles = Array.isArray(data.files)
        ? data.files.filter((file) =>
            getNodeFileRole(file as NodeFileReference) === "code"
            && /(^|\/)main\.py$/i.test(getNodeFileName(file as NodeFileReference))
          )
        : [];
      if (migrationError) add({
        severity: "error",
        category: "implementation",
        code: "unsupported-task-implementation",
        nodeId,
        message: migrationError,
      });
      if (!migrationError && codeFiles.length === 0) {
        if (!implementation.kind) add({
          severity: runtimeSeverity,
          category: "implementation",
          code: "missing-implementation",
          nodeId,
          message: "No Task implementation is attached. Generate code or upload main.py in the Implementation section.",
        });
        else if (["python", "generated-code"].includes(kindValue)) add({
          severity: runtimeSeverity,
          category: "implementation",
          code: "missing-code",
          nodeId,
          message: "No Python implementation is attached. Generate code or upload main.py in the Implementation section.",
        });
      }
    }

    if (kind === "subpipeline") {
      const subpipeline = objectValue(data.subpipeline);
      if (options.reusable || reusablePipelineNestingError(subpipeline.resolved_graph)
        || reusablePipelineNestingError(subpipeline.graph)) {
        add({
          severity: "error", category: "configuration", code: "subpipeline-depth-exceeded",
          nodeId, message: SUBPIPELINE_DEPTH_ERROR,
        });
      }
      const reference = objectValue(subpipeline.reference);
      if (!String(reference.pipeline_uid || "").trim()) {
        add({
          severity: "error",
          category: "configuration",
          code: "missing-subpipeline-reference",
          nodeId,
          message: "Select or create a saved reusable pipeline.",
        });
      }
      if (String(subpipeline.resolution_error || "").trim()) {
        add({
          severity: "error",
          category: "configuration",
          code: "unresolved-subpipeline-reference",
          nodeId,
          message: String(subpipeline.resolution_error),
        });
      }
      const referencedInterface = normalizeSubpipelineInterface(subpipeline.interface, {});
      if (referencedInterface.inputs.length === 0 || referencedInterface.outputs.length === 0) {
        add({
          severity: "error",
          category: "configuration",
          code: "missing-subpipeline-interface",
          nodeId,
          message: "The referenced pipeline must expose at least one input and output.",
        });
      }
      (["inputs", "outputs"] as const).forEach((direction) => {
        referencedInterface[direction].forEach((binding) => {
          const publicPort = ports[direction].find((port) => port.id === binding.id);
          if (!publicPort) {
            add({
              severity: "error",
              category: "ports",
              code: "invalid-subpipeline-interface",
              nodeId,
              message: `Referenced pipeline ${direction.slice(0, -1)} “${binding.name}” is missing from this component.`,
            });
          } else if (!portTypesCompatible(publicPort.type, binding.type)) {
            add({
              severity: "error",
              category: "ports",
              code: "incompatible-subpipeline-interface",
              nodeId,
              message: `Referenced pipeline ${direction.slice(0, -1)} “${binding.name}” has an incompatible type.`,
            });
          }
          });
      });
    }
  });

  const seenConnections = new Set<string>();
  const portConnections: PortConnection[] = [];
  edges.forEach((edge) => {
    const edgeId = String(edge.id || "");
    const sourceId = String(edge.source || "");
    const targetId = String(edge.target || "");
    const sourcePortId = String(edge.sourceHandle || "");
    const targetPortId = String(edge.targetHandle || "");
    const connectionKey = `${sourceId}:${sourcePortId}->${targetId}:${targetPortId}`;
    if (!nodeById.has(sourceId) || !nodeById.has(targetId)) {
      add({ severity: "error", category: "graph", code: "orphan-edge", edgeId, message: "Connection references a missing component." });
      return;
    }
    if (sourceId === targetId) add({ severity: "error", category: "graph", code: "self-edge", edgeId, nodeId: sourceId, message: "A component cannot connect to itself." });
    if (seenConnections.has(connectionKey)) add({ severity: "error", category: "graph", code: "duplicate-edge", edgeId, message: "Duplicate port connection." });
    seenConnections.add(connectionKey);
    if (!sourcePortId || !targetPortId) {
      add({ severity: "error", category: "graph", code: "missing-edge-port", edgeId, nodeId: targetId, message: "Connection must identify both source and target ports." });
      return;
    }
    const sourcePort = portsByNode.get(sourceId)?.outputs.find((port) => port.id === sourcePortId);
    const targetPort = portsByNode.get(targetId)?.inputs.find((port) => port.id === targetPortId);
    if (!sourcePort || !targetPort) {
      add({ severity: "error", category: "graph", code: "unknown-edge-port", edgeId, nodeId: targetId, message: "Connection references a port that does not exist." });
      return;
    }
    portConnections.push({ edgeId, source: sourceId, sourcePort: sourcePortId, target: targetId, targetPort: targetPortId });
    const portIssue = checkConnection(
      effectivePortType(sourcePort.type, inferredOutputs.get(sourceId)?.[sourcePortId]),
      targetPort.type,
    );
    if (portIssue) add({
      severity: portIssue.severity,
      category: "ports",
      // Kind mismatches keep the established code; graded warnings carry their own.
      code: portIssue.code === "incompatible-port-kinds" ? "incompatible-port-types" : portIssue.code,
      edgeId,
      nodeId: targetId,
      message: portIssue.message,
    });
  });

  sharedInputPortIssues(portConnections, nodeById).forEach(add);
  const flowTemplates = Object.fromEntries(nodes
    .filter((node) => normalizeType(node.data?.type) === "flow")
    .map((node) => [String(node.id), String(objectValue(node.data).template_label || "")]));
  mapScopes(
    flowTemplates,
    portConnections,
    Object.fromEntries(nodes.map((node) => [String(node.id), String(objectValue(node.data).label || "")])),
  ).issues.forEach((issue) => add({
    // While drafting, an unfinished map (no Collect yet) is only a warning.
    severity: wiringSeverity,
    category: "graph",
    code: issue.code,
    nodeId: issue.nodeId,
    message: issue.message,
  }));

  const byNode: Record<string, ValidationIssue[]> = {};
  issues.forEach((issue) => {
    if (!issue.nodeId) return;
    (byNode[issue.nodeId] ||= []).push(issue);
  });
  return {
    valid: !issues.some((issue) => issue.severity === "error"),
    issues,
    byNode,
  };
};
