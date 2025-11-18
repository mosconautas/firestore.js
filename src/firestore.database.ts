import { Firestore, type CollectionReference, type DocumentData, type Settings } from "@google-cloud/firestore";
import { IDatabase } from "@mosconautas/database";

export class FirestoreDatabase implements IDatabase<Firestore, Settings> {
    private _client: Firestore | null;
    public get client() {
        if (!this._client) {
            throw new Error("Firestore is not initialized or not installed dependencies '@google-cloud/firestore'");
        }

        return this._client;
    }

    constructor() {
        this._client = null;
    }

    public async initialize(settings?: Settings) {
        this._client = new Firestore(settings);
    }

    public collection<T = DocumentData>(path: string): CollectionReference<T> {
        return this.client.collection(path) as CollectionReference<T>;
    }

    public batch() {
        return this.client.batch();
    }
}
