/**
 * Flappy Bird in FRP
 * Single state stream. Pure reducer. Rendering is the only side effect.
 */

import "./style.css";

import {
    BehaviorSubject,
    Observable,
    catchError,
    concatMap,
    endWith,
    filter,
    from,
    fromEvent,
    interval,
    map,
    merge,
    of,
    scan,
    startWith,
    switchMap,
    take,
    tap,
    timer,
    withLatestFrom,
    EMPTY,
} from "rxjs";
import { fromFetch } from "rxjs/fetch";

/* ===== Constants ===== */

export const Viewport = { CANVAS_WIDTH: 600, CANVAS_HEIGHT: 400 } as const;

export const Birb = {
    WIDTH: 42,
    HEIGHT: 30,
    RADIUS: 14,
    X: 600 * 0.3,
} as const;

export const Constants = {
    PIPE_WIDTH: 50,
    PIPE_SPEED_PX_PER_MS: 0.16,
    TICK_RATE_MS: 16,
    GRAVITY_PX_PER_MS2: 0.0012,
    FLAP_IMPULSE_PX_PER_MS: -0.38,
    INVULN_MS: 650,
    START_LIVES: 3,
} as const;

type Key = "Space" | "KeyR";

/* ===== Types ===== */

export type ScheduledPipe = Readonly<{
    time: number;
    gapY: number;
    gapHeight: number;
}>;
type Pipe = Readonly<{
    id: number;
    x: number;
    gapY: number;
    gapHeight: number;
    scored: boolean;
}>;
type Bird = Readonly<{ x: number; y: number; vy: number }>;
type Frame = Readonly<{ t: number; y: number }>;
type Ghost = Readonly<{ frames: ReadonlyArray<Frame>; y: number | null }>;

type State = Readonly<{
    time: number;
    gameEnd: boolean;
    lives: number;
    score: number;
    pipes: ReadonlyArray<Pipe>;
    bird: Bird;
    invulnUntil: number;
    rngSeed: number;
    totalPipes: number;
    spawnDone: boolean;
    ghost: Ghost;
}>;

const initialState: State = {
    time: 0,
    gameEnd: false,
    lives: Constants.START_LIVES,
    score: 0,
    pipes: [],
    bird: { x: Birb.X, y: Viewport.CANVAS_HEIGHT / 2, vy: 0 },
    invulnUntil: 0,
    rngSeed: Date.now() & 0x7fffffff,
    totalPipes: 0,
    spawnDone: false,
    ghost: { frames: [], y: null },
};

/* ===== Helpers ===== */

const clamp = (x: number, lo: number, hi: number) =>
    Math.max(lo, Math.min(hi, x));
const over = <T>(v: T, f: (x: T) => T): T => f(v);

/** LCG for deterministic randomness */
const lcg = (seed: number) => {
    const a = 1103515245;
    const c = 12345;
    const m = 0x80000000;
    const next = (a * seed + c) % m;
    return { seed: next, rnd: next / m };
};

const within = (lo: number) => (hi: number) => (x: number) =>
    x >= lo && x <= hi;

/** Small hash to seed densifying from CSV contents */
function hashSeed(s: string): number {
    let h = 2166136261 >>> 0;
    for (let i = 0; i < s.length; i++) {
        h ^= s.charCodeAt(i);
        h = Math.imul(h, 16777619) >>> 0;
    }
    return h & 0x7fffffff;
}

/* ===== CSV ===== */

export function parseCsv(csv: string): ScheduledPipe[] {
    const lines = csv
        .trim()
        .split(/\r?\n/)
        .filter(l => l.length > 0);
    const start = /^gap_?y\s*,\s*gap_?height\s*,\s*time/i.test(lines[0])
        ? 1
        : 0;
    return lines
        .slice(start)
        .map(l => l.split(",").map(x => x.trim()))
        .map(([gy, gh, t]) => ({
            gapY: Number(gy),
            gapHeight: Number(gh),
            time: Number(t),
        }))
        .filter(r => [r.gapY, r.gapHeight, r.time].every(Number.isFinite))
        .sort((a, b) => a.time - b.time);
}

/**
 * Densify the schedule:
 * Long gaps are filled with extra pipes at a fixed step.
 * GapY and gapHeight are interpolated with slight deterministic jitter.
 */
export function densifySchedule(
    base: ReadonlyArray<ScheduledPipe>,
    seed: number,
    maxGapSec = 1.2,
    stepSec = 0.8,
    jitterY = 0.1,
    jitterH = 0.06,
): ReadonlyArray<ScheduledPipe> {
    if (base.length <= 1) return base.slice();
    let out: ScheduledPipe[] = [base[0]];
    let s = seed;
    for (let i = 1; i < base.length; i++) {
        const prev = out[out.length - 1];
        const next = base[i];
        const gap = next.time - prev.time;
        if (gap > maxGapSec) {
            const fillers = Math.max(0, Math.floor(gap / stepSec) - 1);
            for (let k = 1; k <= fillers; k++) {
                const t = prev.time + k * stepSec;
                const w = (t - prev.time) / gap;
                const l1 = lcg(s);
                s = l1.seed;
                const l2 = lcg(s);
                s = l2.seed;
                const gy = clamp(
                    (1 - w) * prev.gapY +
                        w * next.gapY +
                        (l1.rnd - 0.5) * jitterY,
                    0.15,
                    0.85,
                );
                const gh = clamp(
                    (1 - w) * prev.gapHeight +
                        w * next.gapHeight +
                        (l2.rnd - 0.5) * jitterH,
                    0.12,
                    0.6,
                );
                out.push({ time: t, gapY: gy, gapHeight: gh });
            }
        }
        out.push(next);
    }
    return out.sort((a, b) => a.time - b.time);
}

/* ===== Collisions ===== */

export function hitBounds(y: number): null | "top" | "bottom" {
    if (y - Birb.RADIUS <= 0) return "top";
    if (y + Birb.RADIUS >= Viewport.CANVAS_HEIGHT) return "bottom";
    return null;
}

export function hitPipe(b: Bird, p: Pipe): null | "top" | "bottom" {
    const inPipeX = within(p.x - Birb.RADIUS)(
        p.x + Constants.PIPE_WIDTH + Birb.RADIUS,
    )(b.x);
    if (!inPipeX) return null;
    const gapCenter = p.gapY * Viewport.CANVAS_HEIGHT;
    const gapHalf = (p.gapHeight * Viewport.CANVAS_HEIGHT) / 2;
    const topBottom = gapCenter - gapHalf;
    const bottomTop = gapCenter + gapHalf;
    const topHit = b.y - Birb.RADIUS <= topBottom;
    const botHit = b.y + Birb.RADIUS >= bottomTop;
    if (topHit && !botHit) return "top";
    if (botHit && !topHit) return "bottom";
    if (topHit && botHit) {
        const dTop = Math.abs(b.y - Birb.RADIUS - topBottom);
        const dBot = Math.abs(b.y + Birb.RADIUS - bottomTop);
        return dTop < dBot ? "top" : "bottom";
    }
    return null;
}

/* ===== Rendering (side effects) ===== */

const bringToForeground = (el: SVGElement): void => {
    el.parentNode?.appendChild(el);
};
const show = (el: SVGElement): void => {
    el.setAttribute("visibility", "visible");
    bringToForeground(el);
};
const hide = (el: SVGElement): void => {
    el.setAttribute("visibility", "hidden");
};

function ensureChild<K extends keyof SVGElementTagNameMap>(
    parent: SVGElement,
    tag: K,
    id: string,
): SVGElementTagNameMap[K] {
    const found = parent.querySelector<SVGElementTagNameMap[K]>(`#${id}`);
    if (found) return found;
    const el = document.createElementNS(parent.namespaceURI, tag);
    el.setAttribute("id", id);
    parent.appendChild(el);
    return el as SVGElementTagNameMap[K];
}

/* small hash for pipe tint */
const hash = (n: number) => {
    let x = n | 0;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    return (x >>> 0) / 0xffffffff;
};

const render = (): ((state: State) => void) => {
    const svg = document.querySelector("#svgCanvas") as SVGSVGElement;
    const livesText = document.querySelector("#livesText") as HTMLElement;
    const scoreText = document.querySelector("#scoreText") as HTMLElement;
    const gameOver = document.querySelector("#gameOver") as SVGElement;

    const label =
        (gameOver?.querySelector("text") as SVGTextElement | null) ??
        (gameOver?.querySelector("div,span") as HTMLElement | null);

    svg.setAttribute(
        "viewBox",
        `0 0 ${Viewport.CANVAS_WIDTH} ${Viewport.CANVAS_HEIGHT}`,
    );

    // decor group for parallax clouds
    const decor = ensureChild(svg, "g", "decor");
    const clouds = ensureChild(decor, "g", "clouds");
    const ensureCloud = (id: string) => {
        const g = ensureChild(clouds, "g", id);
        g.classList.add("cloud");
        const a = ensureChild(g, "circle", `${id}-a`);
        const b = ensureChild(g, "circle", `${id}-b`);
        const c = ensureChild(g, "circle", `${id}-c`);
        a.setAttribute("r", "16");
        b.setAttribute("r", "12");
        c.setAttribute("r", "12");
        a.setAttribute("cx", "0");
        a.setAttribute("cy", "0");
        b.setAttribute("cx", "14");
        b.setAttribute("cy", "-6");
        c.setAttribute("cx", "26");
        c.setAttribute("cy", "0");
        return g;
    };
    const cloud0 = ensureCloud("cloud-0");
    const cloud1 = ensureCloud("cloud-1");
    const cloud2 = ensureCloud("cloud-2");

    const pipesGroup = ensureChild(svg, "g", "pipes");
    const birdImg = ensureChild(svg, "image", "birb") as SVGImageElement;
    birdImg.setAttribute("width", String(Birb.WIDTH));
    birdImg.setAttribute("height", String(Birb.HEIGHT));
    birdImg.setAttribute("href", "assets/birb.png");

    // visible ghost
    const ghostCircle = ensureChild(svg, "circle", "ghost") as SVGCircleElement;
    ghostCircle.setAttribute("r", String(Birb.RADIUS * 0.9));
    ghostCircle.setAttribute("fill", "rgba(255,255,255,0.55)");
    ghostCircle.setAttribute("stroke", "rgba(0,0,0,0.25)");

    return (state: State) => {
        livesText.textContent = String(state.lives);
        scoreText.textContent = String(state.score);
        if (state.gameEnd) {
            if (label) label.textContent = "Restart";
            show(gameOver);
        } else hide(gameOver);

        // parallax clouds
        const W = Viewport.CANVAS_WIDTH;
        const wrap = (x: number, w: number) => ((x % w) + w) % w;
        const cx0 = W - wrap(0.02 * state.time, W + 100);
        const cx1 = W - wrap(0.03 * state.time + 140, W + 140);
        const cx2 = W - wrap(0.018 * state.time + 280, W + 180);
        cloud0.setAttribute("transform", `translate(${cx0}, 60)`);
        cloud1.setAttribute("transform", `translate(${cx1}, 120)`);
        cloud2.setAttribute("transform", `translate(${cx2}, 30)`);

        // bird sprite
        birdImg.setAttribute("x", String(Birb.X - Birb.WIDTH / 2));
        birdImg.setAttribute(
            "y",
            String(state.bird.y - Math.min(Birb.HEIGHT, Birb.RADIUS * 2) / 2),
        );
        const angle = Math.max(-25, Math.min(60, (state.bird.vy / 0.6) * 45));
        birdImg.setAttribute(
            "transform",
            `rotate(${angle} ${Birb.X} ${state.bird.y})`,
        );

        // ghost marker
        if (state.ghost.y != null) {
            ghostCircle.setAttribute("cx", String(Birb.X));
            ghostCircle.setAttribute("cy", String(state.ghost.y));
            show(ghostCircle);
        } else {
            hide(ghostCircle);
        }

        // pipes
        const keep = new Set<string>();
        for (const p of state.pipes) {
            const gid = `pipe-${p.id}`;
            keep.add(gid);
            const g = ensureChild(pipesGroup, "g", gid);

            const topId = `${gid}-top`;
            const bottomId = `${gid}-bottom`;

            const H = Viewport.CANVAS_HEIGHT;
            const gapCenter = p.gapY * H;
            const gapHalf = (p.gapHeight * H) / 2;
            const topHeight = Math.max(0, gapCenter - gapHalf);
            const bottomY = gapCenter + gapHalf;

            // small tint per pipe for visual variety
            const t = 0.85 + 0.15 * hash(p.id);
            const fill = `rgb(${Math.round(120 * t)},${Math.round(200 * t)},${Math.round(
                80 * t,
            )})`;

            const top = ensureChild(g, "rect", topId);
            top.setAttribute("x", String(p.x));
            top.setAttribute("y", "0");
            top.setAttribute("width", String(Constants.PIPE_WIDTH));
            top.setAttribute("height", String(topHeight));
            top.setAttribute("fill", fill);
            top.setAttribute("stroke", "#4aa030");
            top.setAttribute("stroke-width", "3");

            const bottom = ensureChild(g, "rect", bottomId);
            bottom.setAttribute("x", String(p.x));
            bottom.setAttribute("y", String(bottomY));
            bottom.setAttribute("width", String(Constants.PIPE_WIDTH));
            bottom.setAttribute("height", String(Math.max(0, H - bottomY)));
            bottom.setAttribute("fill", fill);
            bottom.setAttribute("stroke", "#4aa030");
            bottom.setAttribute("stroke-width", "3");
        }
        pipesGroup.querySelectorAll<SVGGElement>("g").forEach(g => {
            if (!keep.has(g.id)) g.remove();
        });
    };
};

/* ===== Actions and FRP wiring ===== */

type Tick = Readonly<{ type: "tick"; dt: number }>;
type Flap = Readonly<{ type: "flap" }>;
type Restart = Readonly<{ type: "restart"; frames: ReadonlyArray<Frame> }>;
type Spawn = Readonly<{ type: "spawn"; spec: ScheduledPipe }>;
type SpawnDone = Readonly<{ type: "spawn_done" }>;
type Action = Tick | Flap | Restart | Spawn | SpawnDone;

/* ghost frames as Observable store */
const ghostFrames$ = new BehaviorSubject<ReadonlyArray<Frame>>([]);

/* ===== Reducer factory ===== */
export const makeReduce =
    (schedule: ReadonlyArray<ScheduledPipe>) =>
    (state: State, action: Action): State => {
        if (state.gameEnd && action.type !== "restart") return state;

        type T = (s: State) => State;

        const handleRestart: T = s =>
            action.type !== "restart"
                ? s
                : {
                      ...initialState,
                      totalPipes: schedule.length,
                      spawnDone: false,
                      ghost: {
                          frames: action.frames.slice(),
                          y: action.frames[0]?.y ?? null,
                      },
                      rngSeed: (s.rngSeed ^ 1337) & 0x7fffffff,
                  };

        const handleFlap: T = s =>
            action.type !== "flap"
                ? s
                : {
                      ...s,
                      bird: {
                          ...s.bird,
                          vy: s.bird.vy + Constants.FLAP_IMPULSE_PX_PER_MS,
                      },
                  };

        const advanceTime: T = s =>
            action.type !== "tick" ? s : { ...s, time: s.time + action.dt };

        const onSpawn: T = s =>
            action.type !== "spawn"
                ? s
                : {
                      ...s,
                      pipes: s.pipes.concat({
                          id: (s.time | 0) + s.pipes.length,
                          x: Viewport.CANVAS_WIDTH + Constants.PIPE_WIDTH,
                          gapY: clamp(action.spec.gapY, 0.15, 0.85),
                          gapHeight: clamp(action.spec.gapHeight, 0.12, 0.6),
                          scored: false,
                      }),
                  };

        const onSpawnDone: T = s =>
            action.type !== "spawn_done" ? s : { ...s, spawnDone: true };

        const movePipes: T = s =>
            action.type !== "tick"
                ? s
                : over(s, next => ({
                      ...next,
                      pipes: next.pipes
                          .map(p => ({
                              ...p,
                              x:
                                  p.x -
                                  Constants.PIPE_SPEED_PX_PER_MS *
                                      (action as Tick).dt,
                          }))
                          .filter(p => p.x + Constants.PIPE_WIDTH > 0),
                  }));

        const physics: T = s =>
            action.type !== "tick"
                ? s
                : (() => {
                      const dt = (action as Tick).dt;
                      const vy = s.bird.vy + Constants.GRAVITY_PX_PER_MS2 * dt;
                      const y = clamp(
                          s.bird.y + vy * dt,
                          Birb.RADIUS,
                          Viewport.CANVAS_HEIGHT - Birb.RADIUS,
                      );
                      return { ...s, bird: { ...s.bird, vy, y } };
                  })();

        const score: T = s =>
            action.type !== "tick"
                ? s
                : over(s, next => {
                      const crossed = (p: Pipe) =>
                          !p.scored &&
                          p.x + Constants.PIPE_WIDTH < Birb.X - Birb.RADIUS;
                      const inc = next.pipes.filter(crossed).length;
                      return {
                          ...next,
                          pipes: next.pipes.map(p =>
                              crossed(p) ? { ...p, scored: true } : p,
                          ),
                          score: next.score + inc,
                      };
                  });

        const collide: T = s => {
            if (action.type !== "tick") return s;
            if (s.time < s.invulnUntil) return s;

            let lives = s.lives;
            let inv = s.invulnUntil;
            let seed = s.rngSeed;
            let bird = s.bird;

            const bounce = (dir: "top" | "bottom") => {
                const { seed: s2, rnd } = lcg(seed);
                seed = s2;
                const impulse = 0.28 + 0.32 * rnd;
                bird = { ...bird, vy: dir === "top" ? +impulse : -impulse };
                lives = Math.max(0, lives - 1);
                inv = s.time + Constants.INVULN_MS;
            };

            const boundHit = hitBounds(bird.y);
            if (boundHit) {
                bounce(boundHit);
                return {
                    ...s,
                    bird,
                    lives,
                    invulnUntil: inv,
                    rngSeed: seed,
                };
            }

            for (const p of s.pipes) {
                const h = hitPipe(bird, p);
                if (h) {
                    bounce(h);
                    return {
                        ...s,
                        bird,
                        lives,
                        invulnUntil: inv,
                        rngSeed: seed,
                    };
                }
            }
            return s;
        };

        /**
         * Ghost replay: follow the last run while frames exist.
         * When we pass the final recorded frame, hide the ghost.
         */
        const updateGhost: T = s => {
            if (s.ghost.frames.length === 0) return s;

            const idx = s.ghost.frames.findIndex(f => f.t > s.time);

            let y: number | null;
            if (idx === -1) {
                y = null; // finished replay
            } else if (idx === 0) {
                y = s.ghost.frames[0].y;
            } else {
                y = s.ghost.frames[idx - 1].y;
            }
            return { ...s, ghost: { frames: s.ghost.frames, y } };
        };

        const finish: T = s => {
            const allPassed = s.spawnDone && s.pipes.length === 0;
            const over = s.lives <= 0 || allPassed;
            return over ? { ...s, gameEnd: true } : s;
        };

        return [
            handleRestart,
            handleFlap,
            advanceTime,
            onSpawn,
            onSpawnDone,
            movePipes,
            physics,
            score,
            collide,
            updateGhost,
            finish,
        ].reduce((acc, f) => f(acc), state);
    };

/* ===== Game stream ===== */

export const state$ = (csvContents: string): Observable<State> => {
    const parsed = parseCsv(csvContents);
    const dense = densifySchedule(parsed, hashSeed(csvContents), 1.2, 0.8);

    // Only first keydown per press. Holding the key does not retrigger.
    const key$ = fromEvent<KeyboardEvent>(document, "keydown").pipe(
        filter(e => !e.repeat),
    );
    const fromKey = (code: Key) => key$.pipe(filter(e => e.code === code));

    const flap$ = fromKey("Space").pipe(
        tap(e => e.preventDefault()),
        map((): Action => ({ type: "flap" })),
    );

    const restartKey$ = fromKey("KeyR").pipe(
        withLatestFrom(ghostFrames$),
        map(([, frames]): Action => ({ type: "restart", frames })),
    );

    const gameOverEl = document.getElementById("gameOver") as SVGElement | null;
    const restartClick$ = gameOverEl
        ? fromEvent<MouseEvent>(gameOverEl, "mousedown").pipe(
              withLatestFrom(ghostFrames$),
              map(([, frames]): Action => ({ type: "restart", frames })),
          )
        : EMPTY;

    const spawnTrigger$ = merge(of(null), restartKey$, restartClick$);
    const spawn$ = spawnTrigger$.pipe(
        switchMap(() =>
            from(dense).pipe(
                concatMap(spec =>
                    timer(Math.max(0, spec.time * 1000)).pipe(
                        map((): Action => ({ type: "spawn", spec })),
                    ),
                ),
                endWith({ type: "spawn_done" } as Action),
            ),
        ),
    );

    const tick$ = interval(Constants.TICK_RATE_MS).pipe(
        map((): Action => ({ type: "tick", dt: Constants.TICK_RATE_MS })),
    );

    const startState: State = {
        ...initialState,
        totalPipes: dense.length,
        spawnDone: false,
        ghost: {
            frames: ghostFrames$.value.slice(),
            y: ghostFrames$.value[0]?.y ?? null,
        },
    };

    const reduce = makeReduce(dense);

    // Record frames for ghost. Reducer remains pure.
    let recording: Array<Frame> = [];

    return merge(tick$, flap$, restartKey$, restartClick$, spawn$).pipe(
        startWith({ type: "tick", dt: 0 } as Action),
        scan(reduce, startState),
        tap(s => {
            if (!s.gameEnd) {
                recording.push({ t: s.time, y: s.bird.y });
            } else if (recording.length) {
                ghostFrames$.next(recording.slice());
                recording = [];
            }
        }),
    );
};

/* ===== Bootstrapping ===== */

if (typeof window !== "undefined") {
    const { protocol, hostname, port } = new URL(import.meta.url);
    const baseUrl = `${protocol}//${hostname}${port ? `:${port}` : ""}`;
    const csvUrl = `${baseUrl}/assets/map.csv`;

    const csv$ = fromFetch(csvUrl).pipe(
        switchMap(resp => {
            if (!resp.ok) throw new Error(`Fetch error: ${resp.status}`);
            return resp.text();
        }),
        catchError(err => {
            console.error("Error fetching the CSV file:", err);
            throw err;
        }),
    );

    const click$ = fromEvent(document.body, "mousedown").pipe(take(1));

    csv$.pipe(
        switchMap(contents => click$.pipe(switchMap(() => state$(contents)))),
    ).subscribe(render());
}
