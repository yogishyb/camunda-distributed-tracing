export type Provider = { id: string; label: string; protocol: string };
export type Option = { value: string; label: string };
export type Source = 'KAFKA_CLUSTERS' | 'KAFKA_TOPICS' | 'KAFKA_GROUPS';
export type Field = {
  name: string;
  label: string;
  type: 'TEXT' | 'INTEGER' | 'SELECT';
  required: boolean;
  defaultValue: string | null;
  min: number | null;
  max: number | null;
  maxLength: number | null;
  source: Source | null;
  dependsOn: string | null;
  options: Option[];
};
export type Schema = {
  provider: Provider;
  createPath: string;
  namePattern: string | null;
  workflowRequiredWhen: { field: string; value: string } | null;
  fields: Field[];
};
export type Values = Record<string, string>;

export function initialValues(schema: Schema): Values {
  return Object.fromEntries(schema.fields.map(field => [field.name, field.defaultValue ?? '']));
}

export function changeField(schema: Schema, previous: Values, name: string, value: string): Values {
  if (previous[name] === value) return previous;
  const next = { ...previous, [name]: value };
  // Clear descendants so a cluster change cannot submit a stale topic/group selection.
  const reset = new Set([name]);
  for (let i = 0; i < schema.fields.length; i++) {
    for (const field of schema.fields) {
      if (field.dependsOn && reset.has(field.dependsOn) && !reset.has(field.name)) {
        next[field.name] = field.defaultValue ?? '';
        reset.add(field.name);
      }
    }
  }
  return next;
}

export function requiresWorkflow(schema: Schema, values: Values): boolean {
  const condition = schema.workflowRequiredWhen;
  return !condition || values[condition.field] === condition.value;
}

function integer(value: string, label: string, min = 1, max = Number.MAX_SAFE_INTEGER): number {
  const number = Number(value);
  if (!value || !Number.isSafeInteger(number) || number < min || number > max)
    throw new Error(label + ' must be a whole number between ' + min + ' and ' + max + '.');
  return number;
}

export function toProfilePayload(schema: Schema, values: Values, common: {
  name: string; messageId: string; workflow: string; workflowVersion: string;
}): Record<string, unknown> {
  const name = common.name.trim();
  if (!name || name.length > 100 || (schema.namePattern && !new RegExp('^(?:' + schema.namePattern + ')$').test(name)))
    throw new Error('Enter a valid connection name.');
  const payload: Record<string, unknown> = { name, messageId: integer(common.messageId, 'Message definition') };
  for (const field of schema.fields) {
    const raw = (values[field.name] ?? '').trim();
    if (!raw) {
      if (field.required) throw new Error(field.label + ' is required.');
      continue;
    }
    if (field.maxLength !== null && raw.length > field.maxLength)
      throw new Error(field.label + ' is too long.');
    if (field.type === 'SELECT' && !field.source && !field.options.some(option => option.value === raw))
      throw new Error('Select a valid ' + field.label + '.');
    payload[field.name] = field.type === 'INTEGER'
      ? integer(raw, field.label, field.min ?? 1, field.max ?? Number.MAX_SAFE_INTEGER)
      : raw;
  }
  if (requiresWorkflow(schema, values)) {
    const workflow = common.workflow.trim();
    if (!workflow || workflow.length > 200) throw new Error('Enter a valid BPMN process ID.');
    payload.workflow = workflow;
    payload.workflowVersion = common.workflowVersion.trim()
      ? integer(common.workflowVersion.trim(), 'Workflow version', 1, 2147483647) : null;
  }
  return payload;
}
