import assert from 'node:assert/strict';
import { PassThrough } from 'node:stream';
import { AirPlayReceiver } from '@sonn-audio/node-airplay';
import { test } from './testHarness';
import { AirPlayOutput } from '../src/adapters/outputs/airplay/airplayOutput';
import { createAirplayGroupController } from '../src/application/outputs/airplayGroupController';
import type { AudioManager } from '../src/application/playback/audioManager';
import { removeGroupByLeader, upsertGroup } from '../src/application/groups/groupTracker';
import type { ConfigPort } from '../src/ports/ConfigPort';
import { makeOutputPortsFake } from './fakes/outputPorts';

// A Loxone Music Server Gen 1 hangs when many AirPlay sessions open at once. Its rooms share one
// session instead, in a group on the server that lasts as long as the session.

const HOST = '127.0.0.1';

async function waitUntil(condition: () => boolean, timeoutMs = 5000): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (!condition() && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  return condition();
}

/** The two interfaces of the Music Server that grouping uses, with the groups and players behind them. */
class FakeMusicServer {
  public groups: number[][] = [];
  public readonly players = new Map<number, { volume: number; power: number }>();
  /** Loxone's service does not answer. */
  public broken = false;
  /** Runs while the server is busy grouping. */
  public onSync: () => void = () => undefined;
  /** The first room that leaves takes the whole group with it. */
  public dissolvesAtOnce = false;
  /** Rooms whose saved playlist was loaded twice, because they left without being in a group. */
  public readonly doubled: number[] = [];
  /** Rooms that started by themselves: grouped when a session ended, but no longer when the next one began. */
  public readonly woken: number[] = [];
  private readonly remembered = new Map<number, number[]>();
  private readonly realFetch = globalThis.fetch;

  public start(): void {
    globalThis.fetch = (async (input: Parameters<typeof fetch>[0], init?: Parameters<typeof fetch>[1]) => {
      const url = new URL(String(input));
      if (url.port === '7091') {
        if (this.broken) throw new Error('no answer');
        // As on the real server, a session can end before a room has left its group.
        await new Promise((resolve) => setTimeout(resolve, 20));
        return Response.json(this.loxone(url.pathname.replace('/audio/', '')));
      }
      return url.port === '9000'
        ? Response.json({ result: this.player(JSON.parse(String(init?.body)).params) })
        : this.realFetch(input, init);
    }) as typeof fetch;
  }

  public stop(): void {
    globalThis.fetch = this.realFetch;
  }

  public onAirplay(zone: number, method: string): void {
    const group = this.groups.find((entry) => entry.includes(zone)) ?? [zone];
    if (method === 'TEARDOWN') {
      this.remembered.set(zone, [...group]);
    } else if (method === 'RECORD') {
      this.woken.push(...(this.remembered.get(zone) ?? []).filter((entry) => !group.includes(entry)));
    }
  }

  public volumes(): Record<number, number> {
    return Object.fromEntries([...this.players].map(([zone, player]) => [zone, player.volume]));
  }

  private loxone(command: string): unknown {
    const [zone, action, ...others] = command.split('/');
    if (action === 'sync') {
      const group = this.groups.find((entry) => entry.includes(Number(zone)));
      const joining = others.map(Number);
      if (group) {
        group.push(...joining);
      } else {
        this.groups.push([Number(zone), ...joining]);
      }
      this.onSync();
    } else if (action === 'unsync') {
      if (!this.groups.some((group) => group.includes(Number(zone)))) this.doubled.push(Number(zone));
      if (this.dissolvesAtOnce) this.groups = [];
      this.groups = this.groups
        .map((group) => group.filter((entry) => entry !== Number(zone)))
        .filter((group) => group.length > 1);
    }
    return { getsyncedplayers_result: this.groups.map((group) => ({ players: group.map((playerid) => ({ playerid })) })) };
  }

  private player([id, command]: [string, Array<string | number>]): unknown {
    const player = this.players.get(Number(id.split(':').pop()))!;
    if (command[0] === 'mixer') {
      player.volume = Number(command[2]);
    } else if (command[0] === 'power') {
      player.power = Number(command[1]);
    }
    return { 'mixer volume': player.power ? player.volume : -player.volume, power: player.power };
  }
}

type Room = { output: AirPlayOutput; replace: () => void; opened: () => number; ended: () => number; stop: () => void };

async function inHouse(
  run: (
    rooms: [Room, Room, Room],
    server: FakeMusicServer,
    session: Parameters<AirPlayOutput['play']>[0],
    syncGroup: () => Promise<void>,
  ) => Promise<void>,
): Promise<void> {
  const ports = makeOutputPortsFake({} as ConfigPort);
  const timers: NodeJS.Timeout[] = [];
  Object.assign(ports, {
    airplayGroup: createAirplayGroupController({} as AudioManager),
    engine: {
      ...ports.engine,
      hasSession: () => true,
      createStream: () => {
        const stream = new PassThrough({ highWaterMark: 1 << 22 });
        stream.write(Buffer.alloc(44_100 * 4, 1));
        timers.push(setInterval(() => stream.write(Buffer.alloc(4410 * 4, 1)), 50));
        return stream;
      },
    },
  });
  const server = new FakeMusicServer();
  const rooms: Room[] = [];
  for (const zone of [1, 2, 3]) {
    server.players.set(zone, { volume: 40 + zone, power: 0 });
    const methods: string[] = [];
    const receiver = new AirPlayReceiver(
      { name: `room ${zone}`, port: 0, onRequest: (info) => {
          methods.push(info.method);
          server.onAirplay(zone, info.method);
        } },
      () => undefined,
    );
    const { port } = await receiver.start();
    const config = { host: HOST, port, features: '0x0', musicServerZone: zone };
    const create = (): AirPlayOutput => new AirPlayOutput(80 + zone, `Room ${zone}`, config, ports, 10 * zone);
    rooms.push({
      output: create(),
      replace() {
        void this.output.dispose();
        this.output = create();
      },
      opened: () => methods.filter((method) => method === 'RECORD').length,
      ended: () => methods.filter((method) => method === 'TEARDOWN').length,
      stop: () => receiver.stop(),
    });
  }
  const session = {
    zoneId: 81,
    stream: { id: 'stream-1' },
    playbackSource: { kind: 'url', url: 'http://localhost/stream.flac' },
  } as unknown as Parameters<AirPlayOutput['play']>[0];
  server.start();
  try {
    await run(rooms as [Room, Room, Room], server, session, () => ports.airplayGroup.syncCurrentGroup(81));
  } finally {
    timers.forEach(clearInterval);
    removeGroupByLeader(81);
    for (const room of rooms) {
      await room.output.dispose();
      room.stop();
    }
    await waitUntil(() => server.groups.length === 0, 1000);
    server.stop();
  }
  assert.deepEqual(server.woken, [], 'no room may start by itself');
  assert.deepEqual(server.doubled, [], 'no saved playlist may double');
}

const group = (...members: number[]): unknown =>
  upsertGroup({ leader: 81, members, backend: 'test', source: 'manual' });

test('grouped Music Server rooms share one session, each at its own volume, until it ends', async () => {
  await inHouse(async ([leader, second, third], server, session) => {
    group(81, 82, 83);
    await leader.output.play(session);
    assert.deepEqual([leader.opened(), second.opened(), third.opened()], [1, 0, 0]);
    assert.deepEqual(server.groups, [[1, 2, 3]]);
    assert.ok(await waitUntil(() => server.volumes()[3] === 30));
    assert.deepEqual(server.volumes(), { 1: 10, 2: 20, 3: 30 });
    assert.deepEqual([server.players.get(2)?.power, second.output.isRunning()], [1, true]);

    await second.output.setVolume(55);
    assert.deepEqual(server.volumes(), { 1: 10, 2: 55, 3: 30 });

    // A radio alarm for one room must not sound in the others while the music is paused.
    await leader.output.pause(session);
    assert.ok(await waitUntil(() => server.groups.length === 0), 'a pause should dissolve the group');
    assert.ok(await waitUntil(() => server.players.get(3)?.volume === 43 && leader.ended() === 1));
    assert.deepEqual(server.players.get(2), { volume: 42, power: 0 }, 'the room is as it was');

    await leader.output.resume(session);
    assert.deepEqual([leader.opened(), second.opened(), server.groups], [2, 0, [[1, 2, 3]]]);
    await leader.output.stop(session);
    assert.ok(await waitUntil(() => server.groups.length === 0 && leader.ended() === 2));
  });
});

test('a room that leaves a Music Server group does not end the session, one that joins renews it', async () => {
  await inHouse(async ([leader, , third], server, session) => {
    group(81, 82, 83);
    await leader.output.play(session);
    group(81, 82);
    await third.output.stopLocal();
    await leader.output.play({ ...session, stream: { id: 'stream-2' } } as typeof session);
    assert.deepEqual([server.groups, leader.opened(), leader.ended()], [[[1, 2]], 1, 0]);
    group(81, 82, 83);
    await leader.output.play({ ...session, stream: { id: 'stream-3' } } as typeof session);
    assert.deepEqual(server.groups, [[1, 2, 3]]);
    assert.deepEqual([leader.opened(), third.output.isRunning()], [2, true]);
  });
});

test('rooms that join while the music plays get their volume and a fresh session', async () => {
  await inHouse(async ([leader, , third], server, session, syncGroup) => {
    group(81, 82);
    await leader.output.play(session);
    group(81, 82, 83);
    server.onSync = () => assert.equal(leader.opened(), 1, 'the session reopens after the grouping');
    await syncGroup();
    assert.deepEqual([leader.opened(), third.opened(), server.groups], [2, 0, [[1, 2, 3]]]);
    assert.ok(await waitUntil(() => leader.ended() === 1));
    assert.ok(await waitUntil(() => server.volumes()[3] === 30));
  });
});

test('a stop while rooms join a playing group leaves no session', async () => {
  await inHouse(async ([leader], server, session, syncGroup) => {
    group(81, 82);
    await leader.output.play(session);
    group(81, 82, 83);
    server.onSync = () => void leader.output.stop(session);
    await syncGroup();
    assert.ok(await waitUntil(() => server.groups.length === 0));
    assert.equal(leader.opened() - leader.ended(), 0);
  });
});

test('a stop while the Music Server is still grouping leaves no session and no group', async () => {
  await inHouse(async ([leader], server, session) => {
    group(81, 82, 83);
    server.onSync = () => void leader.output.stop(session);
    await leader.output.play(session);
    assert.ok(await waitUntil(() => server.groups.length === 0));
    assert.equal(leader.opened() - leader.ended(), 0);
    assert.equal(leader.output.isRunning(), false);
  });
});

test('a room taken out while the Music Server is still grouping does not play along', async () => {
  await inHouse(async ([leader, , third], server, session) => {
    group(81, 82, 83);
    server.onSync = () => {
      server.onSync = () => undefined;
      group(81, 82);
      void third.output.stopLocal();
    };
    await leader.output.play(session);
    assert.deepEqual([server.groups, third.output.isRunning(), leader.opened()], [[[1, 2]], false, 1]);
  });
});

test('rooms the Music Server could not group wait for the next track instead of opening sessions', async () => {
  await inHouse(async ([leader, second, third], server, session) => {
    group(81, 82, 83);
    server.broken = true;
    await leader.output.play(session);
    assert.deepEqual([leader.opened(), second.opened(), third.opened()], [1, 0, 0]);
    server.broken = false;
    await leader.output.play({ ...session, stream: { id: 'stream-2' } } as typeof session);
    assert.deepEqual(server.groups, [[1, 2, 3]]);
    assert.deepEqual([leader.opened(), second.opened(), third.opened()], [1, 0, 0]);
  });
});

test('rooms that left a Music Server group stay silent when its leader plays again', async () => {
  await inHouse(async ([leader, second, third], server, session, syncGroup) => {
    group(81, 82);
    await leader.output.play(session);
    // The second room makes way for the third while the music plays.
    group(81, 83);
    second.output.clearLeaderAttachment();
    await syncGroup();
    assert.deepEqual([leader.opened(), third.opened(), server.groups], [2, 0, [[1, 3]]]);
    removeGroupByLeader(81);
    void third.output.stopLocal();
    await leader.output.stop(session);
    await leader.output.play(session);
    assert.deepEqual([leader.opened(), leader.ended(), server.groups], [3, 2, []]);
    assert.ok(await waitUntil(() => server.volumes()[1] === 10), 'the leader is audible again');
  });
});

test('rooms get back what they were set to when the Music Server dissolves their group at once', async () => {
  await inHouse(async ([leader], server, session) => {
    server.dissolvesAtOnce = true;
    group(81, 82, 83);
    await leader.output.play(session);
    await leader.output.stop(session);
    assert.deepEqual([server.groups, leader.ended()], [[], 1]);
    assert.deepEqual([server.players.get(2), server.players.get(3)], [{ volume: 42, power: 0 }, { volume: 43, power: 0 }]);
  });
});

test('a room whose settings changed still plays in a Music Server group', async () => {
  await inHouse(async ([leader, , third], server, session) => {
    // The Music Server gives its rooms new AirPlay ports whenever it starts.
    third.replace();
    await third.output.stop(null);
    group(81, 82, 83);
    await leader.output.play(session);
    assert.deepEqual(server.groups, [[1, 2, 3]]);
  });
});

test('a room that plays alone leaves a group it is still in on the Music Server', async () => {
  await inHouse(async ([leader], server, session) => {
    server.groups = [[3, 1, 2]];
    await leader.output.play(session);
    assert.deepEqual([server.groups, leader.opened()], [[[3, 2]], 1]);
    server.groups = [];
  });
});

test('a room paused alone leaves the playing group on the Music Server until it is played again', async () => {
  await inHouse(async ([leader, second, third], server, session) => {
    group(81, 82, 83);
    await leader.output.play(session);
    assert.equal(leader.output.memberPause(), null, 'the leader plays its own stream');
    await second.output.memberPause()!.hold();
    assert.ok(await waitUntil(() => server.groups[0]?.length === 2 && server.players.get(2)?.volume === 42));
    assert.deepEqual([server.groups, leader.ended(), third.output.isRunning()], [[[1, 3]], 0, true]);

    await leader.output.play({ ...session, stream: { id: 'stream-2' } } as typeof session);
    assert.deepEqual([server.groups, second.output.memberPause()?.isHeld()], [[[1, 3]], true]);

    await second.output.memberPause()!.release(true);
    assert.deepEqual([server.groups, second.output.isRunning(), leader.opened()], [[[1, 2, 3]], true, 2]);
  });
});

test('a group whose only other room is paused plays on, and pausing it all brings that room back', async () => {
  await inHouse(async ([leader, second], server, session) => {
    group(81, 82);
    await leader.output.play(session);
    await second.output.memberPause()!.hold();
    await leader.output.play({ ...session, stream: { id: 'stream-2' } } as typeof session);
    assert.ok(await waitUntil(() => server.groups.length === 0));
    assert.deepEqual([leader.output.isRunning(), leader.ended()], [true, 0]);

    await leader.output.pause(session);
    await leader.output.resume(session);
    assert.deepEqual([server.groups, second.output.memberPause()?.isHeld()], [[[1, 2]], false]);
  });
});

test('a room that played alone ends its session when it joins a group that is not playing', async () => {
  await inHouse(async ([, second], server, session, syncGroup) => {
    await second.output.play({ ...session, zoneId: 82 } as typeof session);
    group(81, 82);
    await syncGroup();
    assert.ok(await waitUntil(() => second.ended() === 1));
    assert.deepEqual([second.output.isRunning(), server.groups], [false, []]);
  });
});
