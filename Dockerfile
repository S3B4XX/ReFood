# Imagen única para los cinco servicios: cada contenedor arranca un
# proceso distinto con `command`. Aunque comparten imagen, cada uno corre
# en su propio espacio de memoria, con su propio ciclo de vida, sus
# propios límites de recursos y sus propias credenciales de base de datos.
FROM node:22-alpine

WORKDIR /app

# Capa de dependencias: se reconstruye solo si cambia el manifiesto.
COPY package.json package-lock.json* ./
RUN npm ci --omit=dev 2>/dev/null || npm install --omit=dev

COPY lib ./lib
COPY services ./services
COPY scripts ./scripts
COPY web ./web

# Contenedor sin root (informe, sección 8: elevación de privilegios).
USER node

ENV NODE_ENV=production
CMD ["node", "services/gateway/index.js"]
