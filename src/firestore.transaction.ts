import type { Firestore, WriteBatch } from "@google-cloud/firestore";
import { IDatabase, ITransaction, ITransactionFactory } from "@mosconautas/database";
import { SystemException } from "@mosconautas/error";

export class FirestoreTransaction implements ITransaction<WriteBatch> {
    private _committed: boolean = false;

    constructor(public readonly session: WriteBatch) {}

    public async commit(): Promise<void> {
        if (this._committed) {
            return;
        }

        await this.session.commit();
        this._committed = true;
    }

    public async rollback(): Promise<void> {
        if (this._committed) {
            throw new SystemException(
                "firestore-transaction/already-committed",
                "Cannot rollback a Firestore transaction after it has been committed.",
            );
        }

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
