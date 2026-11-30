import { InstanceDto } from '@api/dto/instance.dto';
import { ProviderFiles } from '@api/provider/sessions';
import { PrismaRepository } from '@api/repository/repository.service';
import { channelController } from '@api/server.module';
import { Events, Integration } from '@api/types/wa.types';
import { CacheConf, Chatwoot, ConfigService, Database, DelInstance, ProviderSession } from '@config/env.config';
import { Logger } from '@config/logger.config';
import { INSTANCE_DIR, STORE_DIR } from '@config/path.config';
import { NotFoundException } from '@exceptions';
import { execFileSync } from 'child_process';
import EventEmitter2 from 'eventemitter2';
import { existsSync, mkdirSync, readdirSync, renameSync, rmSync, statSync, writeFileSync } from 'fs';
import { join } from 'path';

import { CacheService } from './cache.service';

// darnabt 1127wb F2: who ended the link, from the instance row. ownLogout = our own logout call;
// whatsapp:<code>:<tag>[:<type>] = WhatsApp closed it (e.g. whatsapp:401:conflict:device_removed). Never throws.
export function endedByFrom(row?: any): string {
  try {
    const raw = row?.disconnectionObject;
    const text = typeof raw === 'string' ? raw : JSON.stringify(raw ?? '');
    const code = row?.disconnectionReasonCode;
    if (text.includes('Log out instance')) return 'ownLogout';
    if (code) {
      const tag = /"tag":"([^"]+)"/.exec(text)?.[1] ?? '';
      const type = /"type":"([^"]+)"/.exec(text)?.[1] ?? '';
      return `whatsapp:${code}:${tag}${type ? ':' + type : ''}`;
    }
  } catch {
    // fall through
  }
  return 'unknown';
}

export class WAMonitoringService {
  constructor(
    private readonly eventEmitter: EventEmitter2,
    private readonly configService: ConfigService,
    private readonly prismaRepository: PrismaRepository,
    private readonly providerFiles: ProviderFiles,
    private readonly cache: CacheService,
    private readonly chatwootCache: CacheService,
    private readonly baileysCache: CacheService,
  ) {
    this.removeInstance();
    this.noConnection();

    Object.assign(this.db, configService.get<Database>('DATABASE'));
    Object.assign(this.redis, configService.get<CacheConf>('CACHE'));

    (this as any).providerSession = Object.freeze(configService.get<ProviderSession>('PROVIDER'));
  }

  private readonly db: Partial<Database> = {};
  private readonly redis: Partial<CacheConf> = {};

  private readonly logger = new Logger('WAMonitoringService');
  public readonly waInstances: Record<string, any> = {};
  private readonly delInstanceTimeouts: Record<string, NodeJS.Timeout> = {};

  private readonly providerSession: ProviderSession;

  public delInstanceTime(instance: string) {
    const time = this.configService.get<DelInstance>('DEL_INSTANCE');
    if (typeof time === 'number' && time > 0) {
      // Clear previous timeout if exists
      if (this.delInstanceTimeouts[instance]) {
        clearTimeout(this.delInstanceTimeouts[instance]);
      }

      // Set new timeout and store reference
      this.delInstanceTimeouts[instance] = setTimeout(
        async () => {
          try {
            if (this.waInstances[instance]?.connectionStatus?.state !== 'open') {
              if (this.waInstances[instance]?.connectionStatus?.state === 'connecting') {
                if ((await this.waInstances[instance].integration) === Integration.WHATSAPP_BAILEYS) {
                  await this.waInstances[instance]?.client?.logout('Log out instance: ' + instance);
                  this.waInstances[instance]?.client?.ws?.close();
                  this.waInstances[instance]?.client?.end(undefined);
                }
                this.eventEmitter.emit('remove.instance', instance, 'inner');
              } else {
                this.eventEmitter.emit('remove.instance', instance, 'inner');
              }
            }
          } finally {
            // Clean up timeout reference
            delete this.delInstanceTimeouts[instance];
          }
        },
        1000 * 60 * time,
      );
    }
  }

  public clearDelInstanceTime(instance: string) {
    if (this.delInstanceTimeouts[instance]) {
      clearTimeout(this.delInstanceTimeouts[instance]);
      delete this.delInstanceTimeouts[instance];
    }
  }

  public async instanceInfo(instanceNames?: string[]): Promise<any> {
    if (instanceNames && instanceNames.length > 0) {
      const inexistentInstances = instanceNames ? instanceNames.filter((instance) => !this.waInstances[instance]) : [];

      if (inexistentInstances.length > 0) {
        throw new NotFoundException(
          `Instance${inexistentInstances.length > 1 ? 's' : ''} "${inexistentInstances.join(', ')}" not found`,
        );
      }
    }

    const clientName = this.configService.get<Database>('DATABASE').CONNECTION.CLIENT_NAME;

    const where =
      instanceNames && instanceNames.length > 0
        ? {
            name: {
              in: instanceNames,
            },
            clientName,
          }
        : { clientName };

    const instances = await this.prismaRepository.instance.findMany({
      where,
      include: {
        Chatwoot: true,
        Proxy: true,
        Rabbitmq: true,
        Nats: true,
        Sqs: true,
        Websocket: true,
        Setting: true,
        _count: {
          select: {
            Message: true,
            Contact: true,
            Chat: true,
          },
        },
      },
    });

    return instances;
  }

  public async instanceInfoById(instanceId?: string, number?: string) {
    let instanceName: string;
    if (instanceId) {
      instanceName = await this.prismaRepository.instance.findFirst({ where: { id: instanceId } }).then((r) => r?.name);
      if (!instanceName) {
        throw new NotFoundException(`Instance "${instanceId}" not found`);
      }
    } else if (number) {
      instanceName = await this.prismaRepository.instance.findFirst({ where: { number } }).then((r) => r?.name);
      if (!instanceName) {
        throw new NotFoundException(`Instance "${number}" not found`);
      }
    }

    if (!instanceName) {
      throw new NotFoundException(`Instance "${instanceId}" not found`);
    }

    if (instanceName && !this.waInstances[instanceName]) {
      throw new NotFoundException(`Instance "${instanceName}" not found`);
    }

    const instanceNames = instanceName ? [instanceName] : null;

    return this.instanceInfo(instanceNames);
  }

  // darnabt 2026-11-18 (scan study F2): a logout or removal never deletes a login without a copy. The key folder
  // is MOVED (same volume, one rename) to <INSTANCE_DIR>/_removed/<id>-<time>/ and the creds row is written next
  // to it as session-row.json, with ended-by.json saying who ended the link (ownLogout = our own logout call,
  // whatsapp:<code>:<tag> = WhatsApp closed it). The live paths are then empty exactly as before, so a new link
  // starts clean. Copies older than 7 days (or beyond the newest 5 per instance) are removed. Nothing here ever
  // throws: a failed move falls back to the old delete, a failed copy is one logged line.
  private async backupLogin(instanceId: string, instanceName: string, row?: any) {
    const live = join(INSTANCE_DIR, instanceId);
    const removedDir = join(INSTANCE_DIR, '_removed');
    const dest = join(removedDir, `${instanceId}-${new Date().toISOString().replace(/[:.]/g, '-')}`);
    const endedBy = endedByFrom(row);
    try {
      mkdirSync(dest, { recursive: true, mode: 0o700 });
      if (existsSync(live)) renameSync(live, join(dest, 'keys'));
    } catch (error) {
      this.logger.error(`login backup: move failed for "${instanceName}", deleting as before: ${error?.message ?? error}`);
      rmSync(live, { recursive: true, force: true });
    }
    try {
      writeFileSync(
        join(dest, 'ended-by.json'),
        JSON.stringify({ instanceName, instanceId, endedBy, at: new Date().toISOString() }),
        { mode: 0o600 },
      );
      const session = await this.prismaRepository.session.findUnique({ where: { sessionId: instanceId } });
      if (session?.creds) writeFileSync(join(dest, 'session-row.json'), session.creds, { mode: 0o600 });
      this.logger.warn(
        `login backup: "${instanceName}" kept in _removed/${dest.split('/').pop()} (ended by: ${endedBy}, creds row ${
          session?.creds ? 'copied' : 'not present'
        })`,
      );
    } catch (error) {
      this.logger.error(`login backup: creds copy failed for "${instanceName}": ${error?.message ?? error}`);
    }
    try {
      const keepMs = 7 * 24 * 60 * 60_000;
      const perInstance: Record<string, { path: string; mtime: number }[]> = {};
      for (const name of readdirSync(removedDir)) {
        const path = join(removedDir, name);
        const mtime = statSync(path).mtimeMs;
        if (Date.now() - mtime > keepMs) {
          rmSync(path, { recursive: true, force: true });
          continue;
        }
        const id = name.replace(/-\d{4}-\d{2}-\d{2}T.*$/, '');
        (perInstance[id] ??= []).push({ path, mtime });
      }
      for (const list of Object.values(perInstance)) {
        list.sort((a, b) => b.mtime - a.mtime);
        for (const old of list.slice(5)) rmSync(old.path, { recursive: true, force: true });
      }
    } catch (error) {
      this.logger.warn(`login backup: prune failed: ${error?.message ?? error}`);
    }
  }

  public async cleaningUp(instanceName: string) {
    let instanceDbId: string;
    if (this.db.SAVE_DATA.INSTANCE) {
      const findInstance = await this.prismaRepository.instance.findFirst({
        where: { name: instanceName },
      });

      if (findInstance) {
        const instance = await this.prismaRepository.instance.update({
          where: { name: instanceName },
          data: { connectionStatus: 'close' },
        });

        await this.backupLogin(instance.id, instanceName, findInstance);

        instanceDbId = instance.id;
        await this.prismaRepository.session.deleteMany({ where: { sessionId: instance.id } });
      }
    }

    if (this.redis.REDIS.ENABLED && this.redis.REDIS.SAVE_INSTANCES) {
      await this.cache.delete(instanceName);
      if (instanceDbId) {
        await this.cache.delete(instanceDbId);
      }
    }

    if (this.providerSession?.ENABLED) {
      await this.providerFiles.removeSession(instanceName);
    }
  }

  public async cleaningStoreData(instanceName: string) {
    if (this.configService.get<Chatwoot>('CHATWOOT').ENABLED) {
      const instancePath = join(STORE_DIR, 'chatwoot', instanceName);
      execFileSync('rm', ['-rf', instancePath]);
    }

    const instance = await this.prismaRepository.instance.findFirst({
      where: { name: instanceName },
    });

    if (!instance) return;

    await this.backupLogin(instance.id, instanceName, instance);

    await this.prismaRepository.session.deleteMany({ where: { sessionId: instance.id } });

    await this.prismaRepository.chat.deleteMany({ where: { instanceId: instance.id } });
    await this.prismaRepository.contact.deleteMany({ where: { instanceId: instance.id } });
    await this.prismaRepository.messageUpdate.deleteMany({ where: { instanceId: instance.id } });
    await this.prismaRepository.message.deleteMany({ where: { instanceId: instance.id } });

    await this.prismaRepository.webhook.deleteMany({ where: { instanceId: instance.id } });
    await this.prismaRepository.chatwoot.deleteMany({ where: { instanceId: instance.id } });
    await this.prismaRepository.proxy.deleteMany({ where: { instanceId: instance.id } });
    await this.prismaRepository.rabbitmq.deleteMany({ where: { instanceId: instance.id } });
    await this.prismaRepository.nats.deleteMany({ where: { instanceId: instance.id } });
    await this.prismaRepository.sqs.deleteMany({ where: { instanceId: instance.id } });
    await this.prismaRepository.integrationSession.deleteMany({ where: { instanceId: instance.id } });
    await this.prismaRepository.typebot.deleteMany({ where: { instanceId: instance.id } });
    await this.prismaRepository.websocket.deleteMany({ where: { instanceId: instance.id } });
    await this.prismaRepository.setting.deleteMany({ where: { instanceId: instance.id } });
    await this.prismaRepository.label.deleteMany({ where: { instanceId: instance.id } });

    await this.prismaRepository.instance.delete({ where: { name: instanceName } });
  }

  public async loadInstance() {
    try {
      if (this.providerSession?.ENABLED) {
        await this.loadInstancesFromProvider();
      } else if (this.db.SAVE_DATA.INSTANCE) {
        await this.loadInstancesFromDatabasePostgres();
      } else if (this.redis.REDIS.ENABLED && this.redis.REDIS.SAVE_INSTANCES) {
        await this.loadInstancesFromRedis();
      }
    } catch (error) {
      this.logger.error(error);
    }
  }

  public async saveInstance(data: any) {
    try {
      const clientName = await this.configService.get<Database>('DATABASE').CONNECTION.CLIENT_NAME;
      await this.prismaRepository.instance.create({
        data: {
          id: data.instanceId,
          name: data.instanceName,
          ownerJid: data.ownerJid,
          profileName: data.profileName,
          profilePicUrl: data.profilePicUrl,
          connectionStatus:
            data.integration && data.integration === Integration.WHATSAPP_BAILEYS ? 'close' : (data.status ?? 'open'),
          number: data.number,
          integration: data.integration || Integration.WHATSAPP_BAILEYS,
          token: data.hash,
          clientName: clientName,
          businessId: data.businessId,
        },
      });
    } catch (error) {
      this.logger.error(error);
    }
  }

  public deleteInstance(instanceName: string) {
    try {
      this.eventEmitter.emit('remove.instance', instanceName, 'inner');
    } catch (error) {
      this.logger.error(error);
    }
  }

  private async setInstance(instanceData: InstanceDto) {
    const instance = channelController.init(instanceData, {
      configService: this.configService,
      eventEmitter: this.eventEmitter,
      prismaRepository: this.prismaRepository,
      cache: this.cache,
      chatwootCache: this.chatwootCache,
      baileysCache: this.baileysCache,
      providerFiles: this.providerFiles,
    });

    if (!instance) return;

    instance.setInstance({
      instanceId: instanceData.instanceId,
      instanceName: instanceData.instanceName,
      integration: instanceData.integration,
      token: instanceData.token,
      number: instanceData.number,
      businessId: instanceData.businessId,
      ownerJid: instanceData.ownerJid,
    });

    if (instanceData.connectionStatus === 'open' || instanceData.connectionStatus === 'connecting') {
      this.logger.info(
        `Auto-connecting instance "${instanceData.instanceName}" (status: ${instanceData.connectionStatus})`,
      );
      // darnabt: a boot connect that fails (e.g. the saved login could not be read during a database hiccup)
      // must not leave the number unregistered: register it anyway (state close) and let it retry by itself.
      try {
        await instance.connectToWhatsapp();
      } catch (error) {
        this.logger.error(
          `Auto-connect of "${instanceData.instanceName}" failed, registering it and retrying: ${error?.message ?? error}`,
        );
        if (typeof (instance as any).retryConnectLater === 'function') (instance as any).retryConnectLater();
      }
    } else {
      this.logger.info(
        `Skipping auto-connect for instance "${instanceData.instanceName}" (status: ${instanceData.connectionStatus || 'close'})`,
      );
    }

    this.waInstances[instanceData.instanceName] = instance;
  }

  private async loadInstancesFromRedis() {
    const keys = await this.cache.keys();

    if (keys?.length > 0) {
      await Promise.all(
        keys.map(async (k) => {
          const instanceData = await this.prismaRepository.instance.findUnique({
            where: { id: k.split(':')[1] },
          });

          if (!instanceData) {
            return;
          }

          const instance = {
            instanceId: k.split(':')[1],
            instanceName: k.split(':')[2],
            integration: instanceData.integration,
            token: instanceData.token,
            number: instanceData.number,
            businessId: instanceData.businessId,
            connectionStatus: instanceData.connectionStatus as any, // Pass connection status
          };

          this.setInstance(instance);
        }),
      );
    }
  }

  private async loadInstancesFromDatabasePostgres() {
    const clientName = await this.configService.get<Database>('DATABASE').CONNECTION.CLIENT_NAME;

    // darnabt: a database blip at boot must not leave every number unloaded until the next restart;
    // only this read is retried (nothing is set up yet), up to 12 times 5 s apart
    let instances: any[];
    for (let attempt = 1; ; attempt++) {
      try {
        instances = await this.prismaRepository.instance.findMany({
          where: { clientName: clientName },
        });
        break;
      } catch (error) {
        if (attempt >= 12) throw error;
        this.logger.warn(`loading instances failed (try ${attempt}): ${error?.message ?? error} — retrying in 5s`);
        await new Promise((resolve) => setTimeout(resolve, 5_000));
      }
    }

    if (instances.length === 0) {
      return;
    }

    await Promise.all(
      instances.map(async (instance) => {
        this.setInstance({
          instanceId: instance.id,
          instanceName: instance.name,
          integration: instance.integration,
          token: instance.token,
          number: instance.number,
          businessId: instance.businessId,
          ownerJid: instance.ownerJid,
          connectionStatus: instance.connectionStatus as any, // Pass connection status
        });
      }),
    );
  }

  private async loadInstancesFromProvider() {
    const [instances] = await this.providerFiles.allInstances();

    if (!instances?.data) {
      return;
    }

    await Promise.all(
      instances?.data?.map(async (instanceId: string) => {
        const instance = await this.prismaRepository.instance.findUnique({
          where: { id: instanceId },
        });

        this.setInstance({
          instanceId: instance.id,
          instanceName: instance.name,
          integration: instance.integration,
          token: instance.token,
          businessId: instance.businessId,
          connectionStatus: instance.connectionStatus as any, // Pass connection status
        });
      }),
    );
  }

  private removeInstance() {
    this.eventEmitter.on('remove.instance', async (instanceName: string) => {
      try {
        await this.waInstances[instanceName]?.sendDataWebhook(Events.REMOVE_INSTANCE, null);

        this.clearDelInstanceTime(instanceName);

        this.cleaningUp(instanceName);
        this.cleaningStoreData(instanceName);
      } finally {
        this.logger.warn(`Instance "${instanceName}" - REMOVED`);
      }

      try {
        delete this.waInstances[instanceName];
      } catch (error) {
        this.logger.error(error);
      }
    });
    this.eventEmitter.on('logout.instance', async (instanceName: string) => {
      try {
        // darnabt 1127wb F2: the LOGOUT webhook names who ended the link (row was written before this event fired).
        let endedBy = 'unknown';
        let disconnectionReasonCode: number | null = null;
        try {
          const row = await this.prismaRepository.instance.findFirst({ where: { name: instanceName } });
          endedBy = endedByFrom(row);
          disconnectionReasonCode = (row as any)?.disconnectionReasonCode ?? null;
        } catch (error) {
          this.logger.warn(`logout webhook: could not read row for "${instanceName}": ${error?.message ?? error}`);
        }
        await this.waInstances[instanceName]?.sendDataWebhook(Events.LOGOUT_INSTANCE, {
          instance: instanceName,
          endedBy,
          ownLogout: endedBy === 'ownLogout',
          disconnectionReasonCode,
        });

        this.clearDelInstanceTime(instanceName);

        if (this.configService.get<Chatwoot>('CHATWOOT').ENABLED) {
          this.waInstances[instanceName]?.clearCacheChatwoot();
        }

        this.cleaningUp(instanceName);
      } finally {
        this.logger.warn(`Instance "${instanceName}" - LOGOUT`);
      }
    });
  }

  private noConnection() {
    this.eventEmitter.on('no.connection', async (instanceName) => {
      try {
        await this.waInstances[instanceName]?.client?.logout('Log out instance: ' + instanceName);

        this.waInstances[instanceName]?.client?.ws?.close();

        this.waInstances[instanceName].instance.qrcode = { count: 0 };
        this.waInstances[instanceName].stateConnection.state = 'close';
      } catch (error) {
        this.logger.error({
          localError: 'noConnection',
          warn: 'Error deleting instance from memory.',
          error,
        });
      } finally {
        this.logger.warn(`Instance "${instanceName}" - NOT CONNECTION`);
      }

      // darnabt: the QR limit was reached and nobody scanned, so this number has no login. Every QR wrote
      // connectionStatus 'connecting' to the database; left there, the next bridge start auto-connects it and runs
      // another unattended QR loop (WhatsApp ends each unscanned QR socket after ~3.5 min → 428 → reconnect, 12
      // times). Record 'close' so a boot skips it until someone asks for a QR again.
      try {
        if (this.db.SAVE_DATA.INSTANCE) {
          await this.prismaRepository.instance.updateMany({
            where: { name: instanceName, connectionStatus: 'connecting' },
            data: { connectionStatus: 'close' },
          });
          this.logger.warn(`Instance "${instanceName}" - QR limit reached, saved as close`);
        }
      } catch (error) {
        this.logger.error(`Instance "${instanceName}" - could not save close after QR limit: ${error?.message ?? error}`);
      }
    });
  }
}
