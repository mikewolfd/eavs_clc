import path from 'node:path';
import { defineConfig, type Plugin } from 'vite';
import react from '@vitejs/plugin-react';
import tailwindcss from '@tailwindcss/vite';

const SERVER_SOURCES = path.resolve(import.meta.dirname, 'src/server/sources.ts');
const STATIC_SOURCES = path.resolve(import.meta.dirname, 'src/static/sources.ts');

/** The static site runs the server's data code in the browser, reading saved files instead of live tables. */
function readSavedFiles(): Plugin {
  return {
    name: 'read-saved-files',
    enforce: 'pre',
    async resolveId(source, importer, options) {
      const found = await this.resolve(source, importer, { ...options, skipSelf: true });
      return found?.id === SERVER_SOURCES ? STATIC_SOURCES : found;
    },
  };
}

export default defineConfig(({ mode }) => ({
  plugins: [react(), tailwindcss(), ...(mode === 'static' ? [readSavedFiles()] : [])],
  server: {
    hmr: false,
  },
  build: {
    outDir: 'dist/client',
    emptyOutDir: true,
  },
}));
