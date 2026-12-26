import { createLogger } from '@/shared/logging/logger';

/** Grouping eleven rooms takes the server about five seconds. */
const TIMEOUT_MS = 15_000;

/**
 * A room of a Loxone Music Server Gen 1, which runs ShairTunes2 on a Logitech Media Server.
 *
 * The server answers nothing for seconds while it accepts an AirPlay session, so eight rooms that
 * start together leave it hanging. Rooms that play together are therefore grouped on the server and
 * hear the one session of their leader. The group is dissolved with the session: a radio alarm for
 * one room would otherwise sound in all of them. The rooms leave just before the session ends, as
 * the server remembers those that are still grouped then and starts them with the leader's next one.
 */
export class MusicServerRoom {
  /** One queue per server, because grouping reads the server's groups before it changes them. */
  private static readonly queues = new Map<string, Promise<void>>();
  private readonly log = createLogger('Output', 'MusicServer');
  /** What the room was set to before it joined a group. */
  private before: { volume: number; power: number } | null = null;

  constructor(
    public readonly host: string,
    /** The room's zone on the server, which is also the last byte of its player id. */
    public readonly zone: number,
  ) {}

  /** Make the group of this room exactly these members; without members it plays alone. */
  public lead(members: MusicServerRoom[]): Promise<void> {
    return this.enqueue(async () => {
      this.before = null;
      const groups = await this.groups();
      const wanted = [this.zone, ...members.map((member) => member.zone)];
      let current = groups.find((group) => group.includes(this.zone)) ?? [this.zone];
      if (current.some((zone) => !wanted.includes(zone))) {
        await this.server(`${this.zone}/unsync`);
        current = [this.zone];
      }
      const joining = members.filter((member) => !current.includes(member.zone));
      if (!joining.length) {
        return;
      }
      for (const member of joining) {
        await member.remember();
        if (groups.some((group) => group.includes(member.zone))) {
          await this.server(`${member.zone}/unsync`);
        }
      }
      await this.server(`${this.zone}/sync/${joining.map((member) => member.zone).join('/')}`);
      for (const member of joining) {
        // The second 1 keeps the player from resuming what it played last.
        await member.player(['power', 1, 1]);
      }
      this.log.info('rooms grouped on the Music Server', { leader: this.zone, zones: wanted });
    });
  }

  /** Leave the group, which stops the room, and set the room back to what it was. */
  public async leave(): Promise<void> {
    try {
      await this.enqueue(async () => {
        // The server may have dissolved the whole group already; a second unsync doubles a saved playlist.
        if ((await this.groups()).some((group) => group.includes(this.zone))) {
          // Slow, but after the media server's own unsync the rooms end up at volume 0.
          await this.server(`${this.zone}/unsync`);
        }
        const before = this.before;
        this.before = null;
        if (before) {
          await this.player(['mixer', 'volume', before.volume]);
          await this.player(['power', before.power]);
        }
      });
    } catch (err) {
      this.log.warn('room still grouped on the Music Server', {
        zone: this.zone,
        message: err instanceof Error ? err.message : String(err),
      });
    }
  }

  /** End the session of this room, which the members hear as well, and leave it at this volume. */
  public async endSession(members: MusicServerRoom[], volume: number, teardown: () => Promise<void>): Promise<void> {
    // Leaving takes a moment. Stopping the player instead makes the server hang on the next group.
    await Promise.all([this, ...members].map((room) => room.setVolume(0)));
    members.forEach((member) => void member.leave());
    // Rooms that were taken out just before may still be leaving, too.
    await MusicServerRoom.queues.get(this.host);
    await teardown();
    await this.setVolume(volume);
  }

  public async setVolume(level: number): Promise<void> {
    try {
      await this.player(['mixer', 'volume', level]);
    } catch (err) {
      this.log.debug('volume not applied', {
        zone: this.zone,
        message: err instanceof Error ? err.message : String(err),
      });
    }
  }

  private async remember(): Promise<void> {
    const status = await this.player(['status', '-', 1]);
    // A room that is switched off or muted reports its volume as a negative number.
    this.before ??= { volume: Math.abs(Number(status['mixer volume']) || 0), power: Number(status.power) || 0 };
  }

  private enqueue(task: () => Promise<void>): Promise<void> {
    const run = (MusicServerRoom.queues.get(this.host) ?? Promise.resolve()).then(task);
    MusicServerRoom.queues.set(
      this.host,
      run.catch(() => undefined),
    );
    return run;
  }

  private async groups(): Promise<number[][]> {
    const answer = (await this.server('cfg/getsyncedplayers')) as {
      getsyncedplayers_result?: Array<{ players: Array<{ playerid: number }> }>;
    };
    return (answer.getsyncedplayers_result ?? []).map((group) => group.players.map((player) => player.playerid));
  }

  /** Loxone's own service, which also keeps the Loxone app informed about the groups. */
  private async server(command: string): Promise<unknown> {
    return this.request(`http://${this.host}:7091/audio/${command}`);
  }

  private async player(command: Array<string | number>): Promise<Record<string, unknown>> {
    const id = `00:00:00:11:05:${String(this.zone).padStart(2, '0')}`;
    const body = JSON.stringify({ id: 1, method: 'slim.request', params: [id, command] });
    const answer = await this.request(`http://${this.host}:9000/jsonrpc.js`, { method: 'POST', body });
    return (answer as { result?: Record<string, unknown> }).result ?? {};
  }

  private async request(url: string, init: RequestInit = {}): Promise<unknown> {
    const response = await fetch(url, { ...init, signal: AbortSignal.timeout(TIMEOUT_MS) });
    if (!response.ok) {
      throw new Error(`Music Server answered ${response.status}`);
    }
    return response.json();
  }
}
