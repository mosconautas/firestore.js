import type { CollectionReference, Firestore, Query, WhereFilterOp, WriteBatch } from "@google-cloud/firestore";
import {
    RepositoryBase,
    type Conditions,
    type Filter,
    type FilterMany,
    type FilterPage,
    type IReadRepository,
    type IUnitOfWork,
    type IWriteRepository,
    type Page,
} from "@mosconautas/database";
import { FirestoreCoerce } from "./firestore.coerce";
import { FirestoreMapper } from "./firestore.mapper";

export class FirestoreRepository<T extends { id: string }, S extends object>
    extends RepositoryBase<T, S>
    implements IReadRepository<T>, IWriteRepository<T>
{
    constructor(
        protected readonly _client: Firestore,
        protected readonly _mapper: FirestoreMapper<T, S>,
        protected readonly _collection: CollectionReference<S>,
        protected readonly _unitOfWork?: IUnitOfWork<WriteBatch>
    ) {
        super(_mapper);

        if (!(_mapper instanceof FirestoreMapper)) {
            throw new Error("Mapper must be an instance of FirestoreMapper");
        }
    }

    public async find(filter?: FilterMany<T>): Promise<T[]> {
        const pageSize = super._resolvePageSize(filter);
        const snapshot = await this._filter(this._collection.limit(pageSize), filter).get();
        if (snapshot.empty) {
            return [];
        }

        return await Promise.all(
            snapshot.docs.map((doc) => this._toEntity(FirestoreCoerce.instance.toPlainObject<S>(doc)))
        );
    }

    public async findById(id: string | number): Promise<T | null>;
    public async findById(ids: Array<string | number>): Promise<T[]>;
    public async findById(ids: string | number | Array<string | number>): Promise<T | null | T[]> {
        if (Array.isArray(ids)) {
            return this.find({ where: [["id" as any, "in", ids]] });
        }

        return await this.findOne({ where: [["id" as any, "==", ids]] });
    }

    public async findOne(filter: Filter<T>): Promise<T | null> {
        const snapshot = await this._filter(this._collection.limit(1), filter).get();

        if (snapshot.empty) {
            return null;
        }

        return await this._toEntity(FirestoreCoerce.instance.toPlainObject<S>(snapshot.docs[0]));
    }

    public async paginate(filter?: FilterPage<T>): Promise<Page<T>> {
        const page = Number.isNaN(filter?.page) ? 0 : filter?.page ?? 0;
        const pageSize = super._resolvePageSize(filter);

        let query = this._collection.limit(pageSize);
        if (page > 0) {
            query = query.offset(pageSize * page);
        }

        const snapshot = await this._filter(query, {
            where: filter?.where ?? [],
            orderBy: filter?.orderBy ?? [],
        }).get();

        return {
            total: snapshot.size,
            data: await Promise.all(
                snapshot.docs.map((doc) => this._toEntity(FirestoreCoerce.instance.toPlainObject<S>(doc)))
            ),
        };
    }

    protected async _insert(entity: T, context?: object): Promise<{ inserted: boolean; entity: T }> {
        const schema = await this._toJSON(entity, Object.assign({ isCreate: true }, context));

        if (this._unitOfWork?.isInitialized) {
            this._unitOfWork.transaction.create(this._collection.doc(entity.id.toString()), schema);

            return { inserted: true, entity: entity };
        }

        return await this._collection
            .doc(entity.id.toString())
            .create(schema)
            .then((result) => ({
                entity: entity,
                inserted: result.writeTime !== null,
            }));
    }

    protected async _update(entity: T, context?: object): Promise<{ updated: boolean; entity: T }> {
        const schema = await this._toJSON(entity, context);

        if (this._unitOfWork?.isInitialized) {
            this._unitOfWork.transaction.update(this._collection.doc(entity.id.toString()), schema);

            return { updated: true, entity: entity };
        }

        return await this._collection
            .doc(entity.id.toString())
            .update(schema)
            .then((result) => ({
                entity: entity,
                updated: result.writeTime !== null,
            }));
    }

    protected async _upsert(entity: T, context?: any): Promise<{ saved: boolean; entity: T }> {
        const schema = await this._toJSON(entity, context);

        if (this._unitOfWork?.isInitialized) {
            this._unitOfWork.transaction.set(this._collection.doc(entity.id.toString()), schema);

            return { saved: true, entity: entity };
        }

        return await this._collection
            .doc(entity.id.toString())
            .set(schema)
            .then((result) => ({
                entity: entity,
                saved: result.writeTime !== null,
            }));
    }

    protected async _delete(entity: T): Promise<{ deleted: boolean; entity: T }> {
        const deleted = await this.deleteById(entity.id);

        return {
            entity: entity,
            deleted: deleted,
        };
    }

    protected async _deleteById(id: string | number): Promise<boolean> {
        if (this._unitOfWork?.isInitialized) {
            this._unitOfWork.transaction.delete(this._collection.doc(id.toString()), {
                exists: true,
            });

            return true;
        }

        return await this._collection
            .doc(id.toString())
            .delete({ exists: true })
            .then((result) => result.writeTime !== null);
    }

    protected async _insertes(entities: T[], context?: object): Promise<{ inserted: boolean; entity: T }[]> {
        const transaction = this._client.batch();

        for (const entity of entities) {
            transaction.create(this._collection.doc(entity.id.toString()), await this._toJSON(entity, context));
        }

        return await transaction.commit().then((result) => {
            return result.map((x, i) => ({
                entity: entities[i],
                inserted: x.writeTime !== null,
            }));
        });
    }

    protected async _updates(entities: T[], context?: object): Promise<{ updated: boolean; entity: T }[]> {
        const transaction = this._client.batch();

        for (const entity of entities) {
            transaction.update(this._collection.doc(entity.id.toString()), await this._toJSON(entity, context));
        }

        return await transaction.commit().then((result) => {
            return result.map((x, i) => ({
                entity: entities[i],
                updated: x.writeTime !== null,
            }));
        });
    }

    protected async _upserts(entities: T[], context?: object): Promise<{ saved: boolean; entity: T }[]> {
        const transaction = this._client.batch();

        for (const entity of entities) {
            transaction.set(this._collection.doc(entity.id.toString()), await this._toJSON(entity, context));
        }

        return await transaction.commit().then((result) => {
            return result.map((x, i) => ({
                entity: entities[i],
                saved: x.writeTime !== null,
            }));
        });
    }

    protected async _deletes(entities: T[], context?: object): Promise<{ deleted: boolean; entity: T }[]> {
        return await this._deleteByIds(entities.map((entity) => entity.id.toString())).then((result) => {
            return result.map((deleted, i) => ({
                entity: entities[i],
                deleted: deleted,
            }));
        });
    }

    protected async _deleteByIds(ids: Array<string | number>): Promise<boolean[]> {
        const transaction = this._client.batch();

        for (const id of ids) {
            transaction.delete(this._collection.doc(id.toString()));
        }

        return await transaction.commit().then((result) => {
            return result.map((x) => x.writeTime !== null);
        });
    }

    protected _filter(query: Query, filter?: Filter<T>) {
        if (filter?.where) {
            for (const [key, operation, value] of filter.where) {
                if (operation === "like") {
                    query = query.orderBy(this._mapper.wrapIdentifier(key)).startAt(value).endAt(`${value}\uf8ff`);
                    continue;
                }

                // biome-ignore lint/style/noParameterAssign: <explanation>
                query = query.where(...this._convertConditionToOperation(key, operation, value));
            }
        }

        if (filter?.orderBy) {
            for (const [key, order] of filter.orderBy) {
                // biome-ignore lint/style/noParameterAssign: <explanation>
                query = query.orderBy(this._mapper.wrapIdentifier(key), order);
            }
        }

        return query;
    }

    protected _convertConditionToOperation(
        key: string,
        operation: Conditions,
        value: any
    ): [string, WhereFilterOp, any] {
        switch (operation) {
            case "=":
            case "==":
                return [this._mapper.wrapIdentifier(key), "==", value];
            case "!=":
                return [this._mapper.wrapIdentifier(key), "!=", value];
            case "<":
                return [this._mapper.wrapIdentifier(key), "<", value];
            case "<=":
                return [this._mapper.wrapIdentifier(key), "<=", value];
            case ">":
                return [this._mapper.wrapIdentifier(key), ">", value];
            case ">=":
                return [this._mapper.wrapIdentifier(key), ">=", value];
            case "in":
                return [this._mapper.wrapIdentifier(key), "in", value];
            case "not-in":
                return [this._mapper.wrapIdentifier(key), "not-in", value];
            case "contains":
                return [this._mapper.wrapIdentifier(key), "array-contains", value];
            default:
                throw new Error(`Invalid operation ${operation}`);
        }
    }
}
