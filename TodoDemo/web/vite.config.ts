import { defineConfig } from "vite";
import solidPlugin from "@solidjs/vite-plugin";

// The .NET server (dotnet run in ..) answers /api and /health; Vite serves the page with hot reload.
const server = process.env.TODO_SERVER ?? "http://localhost:5100";

export default defineConfig({
  plugins: [solidPlugin()],
  server: {
    port: 5173,
    proxy: {
      "/api": server,
      "/health": server
    }
  }
});
