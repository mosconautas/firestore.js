import type { Firestore, WriteBatch } from "@google-cloud/firestore";
import type { IUnitOfWork } from "@mosconautas/database";

export class FirestoreUnitOfWork implements IUnitOfWork<WriteBatch> {
    private _batch?: WriteBatch;
    public get transaction() {
        if (!this._batch) {
            throw new Error("Unit of work not initialized");
        }

        return this._batch;
    }

    public get isInitialized(): boolean {
        return this._batch !== undefined && this._batch !== null;
    }

    constructor(public readonly client: Firestore) {}

    public async make(): Promise<WriteBatch> {
        return this.client.batch();
    }

    public async initialize(): Promise<void> {
        this._batch = await this.make();
    }

    public async commit(): Promise<void> {
        await this.transaction.commit();
    }

    public async rollback(): Promise<void> {
        this._batch = undefined;
    }

    public async cancel(): Promise<void> {
        this._batch = undefined;
    }
}
