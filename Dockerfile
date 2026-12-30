FROM node:22-alpine AS builder

WORKDIR /app

COPY package*.json ./
RUN npm ci
COPY tsconfig.json ./
COPY src ./src
RUN npm run build 


FROM node:22-alpine AS runner

WORKDIR /app

# Install ONLY production dependencies
COPY package*.json ./
RUN npm ci --omit=dev

# Copy ONLY the compiled /app/dist folder from Stage 1
COPY --from=builder /app/dist ./dist
COPY src/core/lua ./dist/core/lua 
COPY migrations ./migrations

# Run as non-root user
USER node

EXPOSE 3000
CMD ["node", "dist/entrypoints/api.js"]
