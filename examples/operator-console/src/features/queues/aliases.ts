export function identityLabel(id: string, alias?: string | null) {
  const label = id.trim() === id ? id : JSON.stringify(id);
  return alias ? `${alias} (${label})` : label;
}
