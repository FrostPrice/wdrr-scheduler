export function identityLabel(id, alias) {
  const label = id.trim() === id ? id : JSON.stringify(id);
  return alias ? `${alias} (${label})` : label;
}
