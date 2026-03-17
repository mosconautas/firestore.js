import { Timestamp } from "@google-cloud/firestore";
import { PrimitiveCoerce } from "@mosconautas/coercion";

export class FirestoreCoerce extends PrimitiveCoerce {
    public static readonly instance = new FirestoreCoerce();

    public override toDate(value: any): Date {
        if (value === null || value === undefined) {
            throw new Error(`toDate not convert value "${typeof value}" to date`);
        }

        if (value instanceof Timestamp) {
            return value.toDate();
        }

        if ("toDate" in value && typeof value.toDate === "function") {
            return value.toDate();
        }

        return super.toDate(value);
    }

    public override toPlainObject<T>(value: any): T;
    public override toPlainObject<T>(value: any[]): T[];
    public override toPlainObject<T>(value: any | any[]): T | T[] {
        if (Array.isArray(value)) {
            return value.map((v) => this.toPlainObject(v)) as T[];
        }

        if ("data" in value && typeof value.data === "function") {
            return Object.assign(value.data(), {
                id: value.id,
                createdAt: this.toDate(value.createTime),
                updatedAt: this.toDate(value.updateTime),
            });
        }

        return super.toPlainObject(value);
    }
}

export namespace FirestoreCoerce {
    export const toDate = PrimitiveCoerce.instance.toDate.bind(PrimitiveCoerce.instance);
    export const toPlainObject = PrimitiveCoerce.instance.toPlainObject.bind(PrimitiveCoerce.instance);
}
