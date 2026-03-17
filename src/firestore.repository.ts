import {
    Filter as FSFilter,
    type CollectionReference,
    type Firestore,
    type OrderByDirection,
    type Query,
    type WriteBatch,
} from "@google-cloud/firestore";
import {
    ComparisonOperator,
    Filter,
    IDatabase,
    MatchKeysAndValues,
    RepositoryBase,
    type FilterMany,
    type FilterPage,
    type IReadRepository,
    type IUnitOfWork,
    type IWriteRepository,
    type Page,
    type Predicate,
} from "@mosconautas/database";
import { FirestoreCoerce } from "./firestore.coerce";
import { FirestoreMapper } from "./firestore.mapper";
import { NestedKeyOf } from "@mosconautas/types";

export class FirestoreRepository<T extends { id: string }, S extends object>
    extends RepositoryBase<T, S>
    implements IReadRepository<T>, IWriteRepository<T>
{
    constructor(
        public readonly db: IDatabase<Firestore>,
        public readonly mapper: FirestoreMapper<T, S>,
        public readonly collection: CollectionReference<S>,
        public readonly unitOfWork?: IUnitOfWork<WriteBatch>
    ) {
        super(mapper);

        if (!(mapper instanceof FirestoreMapper)) {
            throw new Error("Mapper must be an instance of FirestoreMapper");
        }
    }

    public async find(filter?: FilterMany<T>): Promise<T[]> {
        const pageSize = super._resolvePageSize(filter);
        const snapshot = await this._filter(this.collection.limit(pageSize), filter).get();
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
        const snapshot = await this._filter(this.collection.limit(1), filter).get();

        if (snapshot.empty) {
            return null;
        }

        return await this._toEntity(FirestoreCoerce.instance.toPlainObject<S>(snapshot.docs[0]));
    }

    public async paginate(filter?: FilterPage<T>): Promise<Page<T>> {
        const page = Number.isNaN(filter?.page) ? 0 : filter?.page ?? 0;
        const pageSize = super._resolvePageSize(filter);

        let query = this.collection.limit(pageSize);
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

    public async count(filter: Filter<T>): Promise<number> {
        const snapshot = await this._filter(this.collection, filter).count().get();

        return snapshot.data().count;
    }

    public async insert(entity: T, context?: object): Promise<{ inserted: boolean; entity: T }>;
    public async insert(entities: T[], context?: object): Promise<{ inserted: boolean; entity: T }[]>;
    public async insert(
        entityOrList: T | T[],
        context?: object
    ): Promise<{ inserted: boolean; entity: T } | { inserted: boolean; entity: T }[]> {
        if (Array.isArray(entityOrList)) {
            const transaction = this.db.client.batch();

            for (const entity of entityOrList) {
                transaction.create(this.collection.doc(entity.id.toString()), await this._toJSON(entity, context));
            }

            return await transaction.commit().then((result) => {
                return result.map((x, i) => ({
                    entity: entityOrList[i],
                    inserted: x.writeTime !== null,
                }));
            });
        }

        const schema = await this._toJSON(entityOrList, Object.assign({ isCreate: true }, context));

        if (this.unitOfWork?.isInitialized) {
            this.unitOfWork.transaction.create(this.collection.doc(entityOrList.id.toString()), schema);

            return { inserted: true, entity: entityOrList };
        }

        return await this.collection
            .doc(entityOrList.id.toString())
            .create(schema)
            .then((result) => ({
                entity: entityOrList,
                inserted: result.writeTime !== null,
            }));
    }

    public update(entity: T, context?: object): Promise<{ updated: boolean; entity: T }>;
    public update(entities: T[], context?: object): Promise<{ updated: boolean; entity: T }[]>;
    public async update(
        entityOrList: T | T[],
        context?: object
    ): Promise<{ updated: boolean; entity: T } | { updated: boolean; entity: T }[]> {
        if (Array.isArray(entityOrList)) {
            const transaction = this.db.client.batch();

            for (const entity of entityOrList) {
                transaction.update(this.collection.doc(entity.id.toString()), await this._toJSON(entity, context));
            }

            return await transaction.commit().then((result) => {
                return result.map((x, i) => ({
                    entity: entityOrList[i],
                    updated: x.writeTime !== null,
                }));
            });
        }

        const schema = await this._toJSON(entityOrList, context);

        if (this.unitOfWork?.isInitialized) {
            this.unitOfWork.transaction.update(this.collection.doc(entityOrList.id.toString()), schema);

            return { updated: true, entity: entityOrList };
        }

        return await this.collection
            .doc(entityOrList.id.toString())
            .update(schema)
            .then((result) => ({
                entity: entityOrList,
                updated: result.writeTime !== null,
            }));
    }

    public save(entity: T, context?: any): Promise<{ saved: boolean; entity: T }>;
    public save(entities: T[], context?: any): Promise<{ saved: boolean; entity: T }[]>;
    public async save(
        entityOrList: T | T[],
        context?: object
    ): Promise<{ saved: boolean; entity: T } | { saved: boolean; entity: T }[]> {
        if (Array.isArray(entityOrList)) {
            const transaction = this.db.client.batch();

            for (const entity of entityOrList) {
                transaction.set(this.collection.doc(entity.id.toString()), await this._toJSON(entity, context));
            }

            return await transaction.commit().then((result) => {
                return result.map((x, i) => ({
                    entity: entityOrList[i],
                    saved: x.writeTime !== null,
                }));
            });
        }

        const schema = await this._toJSON(entityOrList, context);

        if (this.unitOfWork?.isInitialized) {
            this.unitOfWork.transaction.set(this.collection.doc(entityOrList.id.toString()), schema);

            return { saved: true, entity: entityOrList };
        }

        return await this.collection
            .doc(entityOrList.id.toString())
            .set(schema)
            .then((result) => ({
                entity: entityOrList,
                saved: result.writeTime !== null,
            }));
    }

    public async set(predicate: Predicate<T>, schema: MatchKeysAndValues<T>, context?: any): Promise<{ updated: boolean; total: number; }> {
        const snapshot = await this._filter(this.collection, { where: predicate }).get();
        if (snapshot.empty) {
            return { updated: false, total: 0 };
        }

        const mappedSchema: Record<string, any> = {};
        for (const k in schema) {
            mappedSchema[this.mapper.wrapIdentifier(k)] = schema[k as NestedKeyOf<T>];
        }

        if (this.unitOfWork?.isInitialized) {
            for (const doc of snapshot.docs) {
                this.unitOfWork.transaction.update(doc.ref, mappedSchema);
            }

            return { updated: true, total: snapshot.size };
        }

        const transaction = this.db.client.batch();
        for (const doc of snapshot.docs) {
            transaction.update(doc.ref, mappedSchema);
        }

        return await transaction.commit().then(() => ({ updated: true, total: snapshot.size }));
    }

    public async delete(predicate: Predicate<T>): Promise<{ total: number }> {
        const snapshot = await this._filter(this.collection, { where: predicate }).get();
        if (snapshot.empty) {
            return { total: 0 };
        }

        if (this.unitOfWork?.isInitialized) {
            for (const doc of snapshot.docs) {
                this.unitOfWork.transaction.delete(doc.ref);
            }

            return { total: snapshot.size };
        }

        const transaction = this.db.client.batch();
        for (const doc of snapshot.docs) {
            transaction.delete(doc.ref);
        }

        return await transaction.commit().then(() => ({ total: snapshot.size }));
    }

    public async deleteById(id: string | number): Promise<boolean>;
    public async deleteById(ids: Array<string | number>): Promise<boolean[]>;
    public async deleteById(ids: string | number | Array<string | number>): Promise<boolean | boolean[]> {
        if (Array.isArray(ids)) {
            const transaction = this.db.client.batch();

            for (const id of ids) {
                transaction.delete(this.collection.doc(id.toString()));
            }

            return await transaction.commit().then((result) => {
                return result.map((x) => x.writeTime !== null);
            });
        }

        if (this.unitOfWork?.isInitialized) {
            this.unitOfWork.transaction.delete(this.collection.doc(ids.toString()), {
                exists: true,
            });

            return true;
        }

        return await this.collection
            .doc(ids.toString())
            .delete({ exists: true })
            .then((result) => result.writeTime !== null);
    }

    protected _filter(query: Query, filters?: Filter<T>) {
        if (filters?.where) {
            for (const filter of this._convertPredicateToFilter(filters.where)) {
                query = query.where(filter);
            }
        }

        if (filters?.orderBy) {
            for (const [key, order] of filters.orderBy) {
                // biome-ignore lint/style/noParameterAssign: <explanation>
                query = query.orderBy(this.mapper.wrapIdentifier(key), (order as OrderByDirection) ?? "desc");
            }
        }

        return query;
    }

    protected _convertPredicateToFilter(predicate: Predicate<T>): FSFilter[] {
        const filters: FSFilter[] = [];

        for (let i = 0; i < predicate.length; i++) {
            const condition = predicate[i];
            if (typeof condition === "string") {
                continue;
            }

            filters.push(this._convertConditionToOperation(...condition));

            const operator = predicate[i - 1];
            if (typeof operator === "string") {
                const right = filters.pop()!;
                const left = filters[filters.length - 1];

                switch (operator) {
                    case "||":
                    case "or":
                        if (Array.isArray(left)) {
                            left.push(right);
                        } else {
                            filters.push([filters.pop()!, right]);
                        }
                        break;
                    case "&&":
                    case "and":
                        filters.push(right);
                        break;
                    default:
                        throw new Error(`Invalid operator ${operator}`);
                }
            }
        }

        return filters.map((filter) => {
            if (Array.isArray(filter)) {
                return FSFilter.or(...filter);
            }

            return filter;
        });
    }

    protected _convertConditionToOperation(key: string, operation: ComparisonOperator, value: any): FSFilter {
        switch (operation) {
            case "=":
            case "==":
                return FSFilter.where(this.mapper.wrapIdentifier(key), "==", value);
            case "!=":
                return FSFilter.where(this.mapper.wrapIdentifier(key), "!=", value);
            case "<":
                return FSFilter.where(this.mapper.wrapIdentifier(key), "<", value);
            case "<=":
                return FSFilter.where(this.mapper.wrapIdentifier(key), "<=", value);
            case ">":
                return FSFilter.where(this.mapper.wrapIdentifier(key), ">", value);
            case ">=":
                return FSFilter.where(this.mapper.wrapIdentifier(key), ">=", value);
            case "in":
                return FSFilter.where(this.mapper.wrapIdentifier(key), "in", value);
            case "contains":
                return FSFilter.where(this.mapper.wrapIdentifier(key), "array-contains", value);
            case "is-null":
                return FSFilter.where(this.mapper.wrapIdentifier(key), "==", null);
            case "between":
                throw new Error("Between operation is not supported in Firestore.");
            case "intersects":
                throw new Error("Intersects operation is not supported in Firestore.");
            case "match":
                throw new Error("Match operation is not supported in Firestore for direct where clauses.");
            default:
                throw new Error(`Invalid operation ${operation}`);
        }
    }
}
