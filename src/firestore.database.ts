import { Firestore, type CollectionReference, type DocumentData, type Settings } from "@google-cloud/firestore";
import { IDatabase } from "@mosconautas/database";

export class FirestoreDatabase implements IDatabase<Firestore, Settings> {
    private _driver: Firestore | null;
    public get driver() {
        if (!this._driver) {
            throw new Error("Firestore is not initialized or not installed dependencies '@google-cloud/firestore'");
        }

        return this._driver;
    }

    constructor() {
        this._driver = null;
    }

    public async config(settings?: Settings) {
        this._driver = new Firestore(settings);
    }

    public collection<T = DocumentData>(path: string): CollectionReference<T> {
        return this.driver.collection(path) as CollectionReference<T>;
    }

    public batch() {
        return this.driver.batch();
    }
}
