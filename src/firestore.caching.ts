import type { CollectionReference } from "@google-cloud/firestore";
import { type ICaching, CachingBase, ItemStat } from "@mosconautas/caching";

export class FirestoreCaching extends CachingBase implements ICaching {
    constructor(private readonly collection: CollectionReference) {
        super();
    }

    public async get(key: string): Promise<string | null>;
    public async get<T = object>(key: string, options?: { parse?(value: string): T }): Promise<T | null>;
    public async get<T = object>(key: string, options?: { defaultValue: T; parse?(value: string): T }): Promise<T>;
    public async get<T = object>(
        key: string,
        options?: { defaultValue?: T; parse?(value: string): T }
    ): Promise<T | string | null> {
        const doc = await this.collection.doc(key).get();
        if (!doc.exists) {
            return options?.defaultValue ?? null;
        }

        const value = doc.data();
        if (!value) {
            return options?.defaultValue ?? null;
        }

        if (value.expires !== null && value.expires < Date.now()) {
            await this.delete(key);

            return options?.defaultValue ?? null;
        }

        return options?.parse ? options.parse(value.value) : value.value;
    }

    public async set<T = string | object>(
        key: string,
        value: T,
        options?: {
            stringify?(value: T): string;
            timeToLiveInSeconds?: number;
        }
    ): Promise<boolean> {
        const val = this.stringify(value, options?.stringify);

        return await this.collection
            .doc(key)
            .set({
                value: val,
                expires: options?.timeToLiveInSeconds ? Date.now() + options.timeToLiveInSeconds * 1000 : null,
            })
            .then(() => true)
            .catch(() => false);
    }

    public async has(key: string): Promise<boolean> {
        const doc = await this.collection.doc(key).get();

        return doc.exists;
    }

    public async delete(key: string): Promise<boolean> {
        return await this.collection
            .doc(key)
            .delete()
            .then(() => true)
            .catch(() => false);
    }

    public async keys(): Promise<string[]> {
        throw new Error("Method not implemented.");
    }

    public async stats(): Promise<{ keys: number; size: number }>;
    public async stats(key: string): Promise<ItemStat | null>;
    public async stats(key?: string): Promise<{ keys: number; size: number } | ItemStat | null> {
        throw new Error("Method not implemented.");
    }

    public async clear(): Promise<void> {
        const docs = await this.collection.listDocuments();
        await Promise.all(docs.map((doc) => doc.delete()));
    }
}
