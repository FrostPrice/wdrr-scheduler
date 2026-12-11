import { defineConfig } from 'vite';

export default defineConfig(({ command }) => {
  // Keep the JSX transform and React runtime in the same mode in application shells.
  if (command === 'build') process.env.NODE_ENV = 'production';

  return {
    build: {
      rollupOptions: {
        output: {
          entryFileNames: 'console.js',
          assetFileNames: 'console[extname]',
        },
      },
    },
  };
});
