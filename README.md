# Flappy Birb

**A browser game built with functional reactive programming.**

Flappy Birb is a TypeScript game demonstrating event-driven application design with RxJS. Rather than relying on a conventional imperative game loop for all state changes, it uses reactive streams and declarative state transformations to coordinate gameplay and SVG rendering.

## Features

- Reactive game state and input streams.
- SVG-based rendering.
- Randomised obstacles and collision detection.
- Scoring, game-over and restart functionality.
- Declarative and functional programming patterns.

## Technology stack

TypeScript · RxJS · SVG · Browser APIs

## Architecture

```mermaid
flowchart LR
    A[Player input and game events] --> B[RxJS streams]
    B --> C[State transformations]
    C --> D[Game state]
    D --> E[SVG rendering]
```

## Running the game

Use the original project's dependency manifest and documented development scripts. Check `package.json` for the supported package manager and available start/build commands rather than assuming a particular bundler. Open the resulting application in a browser and use its implemented controls.

## Engineering focus

Reactive programming, event composition, state transitions, functional design, collision logic and browser-based rendering.
