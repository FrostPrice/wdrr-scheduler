export type Scope = readonly [namespace: string, tenant: string, provider: string];

export type SelectUser = { user: string; setUser: (user: string) => void };
