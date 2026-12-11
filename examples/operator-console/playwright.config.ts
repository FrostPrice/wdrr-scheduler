import { defineConfig } from '@playwright/test';

export default defineConfig({
  testDir: './test',
  testMatch: '*.spec.ts',
  workers: 1,
  reporter: 'list',
  use: {
    browserName: 'chromium',
    locale: 'en-US',
    launchOptions: { executablePath: process.env.WDRR_CONSOLE_CHROMIUM_PATH },
  },
});
