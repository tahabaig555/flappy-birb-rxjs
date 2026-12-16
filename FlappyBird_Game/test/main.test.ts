import { describe, it, expect } from "vitest";
import {
    Birb,
    Constants,
    Viewport,
    hitBounds,
    hitPipe,
    densifySchedule,
    parseCsv,
    makeReduce,
    type ScheduledPipe,
} from "../src/main";

/* helper to build state for reducer tests without bootstrapping */
const mkState = (overrides: Partial<any> = {}) => ({
    time: 0,
    gameEnd: false,
    lives: 3,
    score: 0,
    pipes: [] as any[],
    bird: { x: Birb.X, y: Viewport.CANVAS_HEIGHT / 2, vy: 0 },
    invulnUntil: 0,
    rngSeed: 123,
    totalPipes: 0,
    spawnDone: false,
    ghost: { frames: [], y: null },
    ...overrides,
});

describe("hitBounds", () => {
    it("detects top hit", () => {
        const y = Birb.RADIUS - 1;
        expect(hitBounds(y)).toBe("top");
    });
    it("detects bottom hit", () => {
        const y = Viewport.CANVAS_HEIGHT - Birb.RADIUS + 1;
        expect(hitBounds(y)).toBe("bottom");
    });
    it("returns null when inside bounds", () => {
        expect(hitBounds(Viewport.CANVAS_HEIGHT / 2)).toBeNull();
    });
});

describe("hitPipe", () => {
    const pipe = {
        id: 1,
        x: Birb.X - Constants.PIPE_WIDTH / 2,
        gapY: 0.5,
        gapHeight: 0.3,
        scored: false,
    };
    it("no collision when outside x-range", () => {
        const b = { x: Birb.X - 200, y: 200, vy: 0 };
        expect(hitPipe(b as any, pipe as any)).toBeNull();
    });
    it("hits top when above gap", () => {
        const b = { x: Birb.X, y: 20, vy: 0 };
        expect(hitPipe(b as any, pipe as any)).toBe("top");
    });
    it("hits bottom when below gap", () => {
        const b = { x: Birb.X, y: 390, vy: 0 };
        expect(hitPipe(b as any, pipe as any)).toBe("bottom");
    });
});

describe("densifySchedule", () => {
    it("inserts extra pipes in long gaps", () => {
        const base: ScheduledPipe[] = [
            { time: 0, gapY: 0.5, gapHeight: 0.25 },
            { time: 3.0, gapY: 0.6, gapHeight: 0.25 },
        ];
        const dense = densifySchedule(base, 42, 1.2, 0.8);
        expect(dense.length).toBeGreaterThan(base.length);
        // times are monotonic
        const times = dense.map(d => d.time);
        const sorted = [...times].sort((a, b) => a - b);
        expect(times).toEqual(sorted);
    });
});

describe("scoring through reducer", () => {
    it("increments score when a pipe is passed", () => {
        // build a reducer with an empty schedule
        const reduce = makeReduce([]);
        // place a pipe slightly to the right so that one tick moves it past the bird
        const start = mkState({
            pipes: [
                {
                    id: 1,
                    x: Birb.X - Constants.PIPE_WIDTH + 1,
                    gapY: 0.5,
                    gapHeight: 0.3,
                    scored: false,
                },
            ],
        });

        // one tick will move pipe left by speed*dt and make it passed
        const afterMove = reduce(start, {
            type: "tick",
            dt: Constants.TICK_RATE_MS,
        });
        const afterScore = reduce(afterMove, { type: "tick", dt: 0 });

        expect(afterScore.score).toBe(1);
        expect((afterScore.pipes[0] as any).scored).toBe(true);
    });
});

describe("parseCsv", () => {
    it("parses with or without header", () => {
        const csv = "gap_y,gap_height,time\n0.5,0.25,1\n0.6,0.2,2";
        const rows = parseCsv(csv);
        expect(rows.length).toBe(2);
        expect(rows[0].gapY).toBeCloseTo(0.5);
    });
});
