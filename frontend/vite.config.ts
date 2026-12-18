import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

// The Go binary embeds ../web/dist. During development run the Go server
// (go run . --no-browser) and `npm run dev`; API calls are proxied to it.
export default defineConfig({
  plugins: [react()],
  build: { outDir: '../web/dist', emptyOutDir: true, chunkSizeWarningLimit: 1000 },
  server: { proxy: { '/api': 'http://127.0.0.1:9871' } },
})
