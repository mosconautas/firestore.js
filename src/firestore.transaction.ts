import type { Firestore, WriteBatch } from "@google-cloud/firestore";
import { IDatabase, ITransaction, ITransactionFactory } from "@mosconautas/database";

export class FirestoreTransaction implements ITransaction<WriteBatch> {
    constructor(public readonly session: WriteBatch) {}

    public async commit(): Promise<void> {
        await this.session.commit();
    }

    public async rollback(): Promise<void> {
        return Promise.resolve();
    }

    public async end(): Promise<void> {
        return Promise.resolve();
    }
}

export class FirestoreTransactionFactory implements ITransactionFactory<WriteBatch> {
    constructor(private readonly database: IDatabase<Firestore>) {}

    public async begin(): Promise<ITransaction<WriteBatch>> {
        return new FirestoreTransaction(this.database.driver.batch());
    }
}
