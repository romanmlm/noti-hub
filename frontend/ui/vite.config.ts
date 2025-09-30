import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

// Build output goes to ../cmd/ui/web so Go can embed it.
export default defineConfig({
plugins: [react()],
build: {
outDir: '../cmd/ui/web',
emptyOutDir: true
},
server: {
port: 5173,
strictPort: true
}
});
