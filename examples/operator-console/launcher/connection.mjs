export function managementUrl(value) {
  const message = 'Use an HTTPS management URL or an explicit loopback HTTP URL';
  if (typeof value !== 'string' || !/^https?:\/\/[^/?#]+/.test(value) || /[\s\\?#\x00-\x1f\x7f]/.test(value)
    || value.split('/')[2].includes('@')) throw new Error(message);
  let url;
  try {
    url = new URL(value);
  } catch {
    throw new Error(message);
  }
  // Compare the original authority as URL normalizes alternate IPv4 spellings.
  const loopback = /^(127\.0\.0\.1|\[::1\]|localhost)(?::[0-9]+)?$/i.test(value.split('/')[2]);
  if (!url.hostname || url.port === '0' || (url.protocol !== 'https:' && !loopback)) throw new Error(message);
  return url;
}

export function validToken(value) {
  return typeof value === 'string' && value.length > 0 && !/[^A-Za-z0-9._~+/=-]/.test(value);
}
