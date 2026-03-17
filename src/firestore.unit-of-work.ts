import type { Firestore, WriteBatch } from "@google-cloud/firestore";
import { IDatabase, UnitOfWork } from "@mosconautas/database";
import { FirestoreTransactionFactory } from "./firestore.transaction";

export class FirestoreUnitOfWork extends UnitOfWork<WriteBatch> {
    constructor(database: IDatabase<Firestore>) {
        super(new FirestoreTransactionFactory(database));
    }
}
