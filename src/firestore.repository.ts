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
    Context,
    Filter,
    IDatabase,
    MatchKeysAndValues,
    Page,
    RepositoryBase,
    TransactionContext,
    type FilterMany,
    type FilterPage,
    type IReadRepository,
    type IWriteRepository,
    type Predicate,
} from "@mosconautas/database";
import { NestedKeyOf } from "@mosconautas/types";
import { FirestoreCoerce } from "./firestore.coerce";
import { FirestoreMapper } from "./firestore.mapper";

export class FirestoreRepository<T extends { id: string }, S extends object>
    extends RepositoryBase<T, S>
    implements IReadRepository<T>, IWriteRepository<T>
{
    public get session(): WriteBatch | null {
        return TransactionContext.get<WriteBatch>()?.session ?? null;
    }
    public get hasSession(): boolean {
        return TransactionContext.hasSession();
    }

    constructor(
        public readonly db: IDatabase<Firestore>,
        public readonly mapper: FirestoreMapper<T, S>,
        public readonly collection: CollectionReference<S>,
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
            snapshot.docs.map((doc) => this._toEntity(FirestoreCoerce.instance.toPlainObject<S>(doc))),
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

    public async paginate(filters?: FilterPage<T>): Promise<Page<T>> {
        const page = filters?.page;
        const pageSize = this._resolvePageSize(filters);
        const direction = filters?.direction ?? "next";

        let query: Query = this._filter(this.collection, {
            where: filters?.where ?? [],
            orderBy: [...(filters?.orderBy ?? []), ["id" as any, "asc"]],
        });

        if (typeof page === "number") {
            const snapshot = await query
                .offset(page * pageSize)
                .limit(pageSize)
                .get();

            const items = await Promise.all(
                snapshot.docs.map((doc) => this._toEntity(FirestoreCoerce.instance.toPlainObject<S>(doc))),
            );

            return new Page<T>({
                data: items,
                pageSize,
                pageToken: null,
                nextPageToken: null,
                prevPageToken: null,
            });
        }

        if (filters?.pageToken) {
            const cursorDoc = await this.collection.doc(filters.pageToken.toString()).get();

            if (cursorDoc.exists) {
                if (direction === "back") {
                    query = query.endBefore(cursorDoc).limitToLast(pageSize + 1);
                } else {
                    query = query.startAfter(cursorDoc).limit(pageSize + 1);
                }
            } else {
                query = query.limit(pageSize + 1);
            }
        }

        const snapshot = await query.get();
        const hasMore = snapshot.size > pageSize;

        const docs = snapshot.docs.slice(0, hasMore ? pageSize : snapshot.docs.length);

        const items = await Promise.all(
            docs.map((doc) => this._toEntity(FirestoreCoerce.instance.toPlainObject<S>(doc))),
        );

        const prevPageToken = items.length > 0 ? String(items[0].id) : null;
        const nextPageToken = items.length > 0 ? String(items[items.length - 1].id) : null;

        return new Page<T>({
            data: items,
            pageSize: pageSize,
            pageToken: filters?.pageToken ?? null,
            nextPageToken:
                hasMore && direction === "next"
                    ? nextPageToken
                    : direction === "back"
                      ? (filters?.pageToken ?? null)
                      : null,
            prevPageToken:
                hasMore && direction === "back"
                    ? prevPageToken
                    : direction === "next" && filters?.pageToken
                      ? filters.pageToken
                      : null,
        });
    }

    public async count(filter: Filter<T>): Promise<number> {
        const snapshot = await this._filter(this.collection, filter).count().get();

        return snapshot.data().count;
    }

    public async insert(entity: T, context?: Context): Promise<T>;
    public async insert(entities: T[], context?: Context): Promise<T[]>;
    public async insert(entityOrList: T | T[], context?: Context): Promise<T | T[]> {
        if (Array.isArray(entityOrList)) {
            const session = this.session ?? this.db.driver.batch();

            for (const entity of entityOrList) {
                session.create(this.collection.doc(entity.id.toString()), await this._toJSON(entity, context));
            }

            if (this.hasSession) {
                return entityOrList;
            }

            return await session.commit().then(() => {
                return entityOrList;
            });
        }

        const schema = await this._toJSON(entityOrList, Object.assign({ isCreate: true }, context));
        if (this.hasSession) {
            this.session!.create(this.collection.doc(entityOrList.id.toString()), schema);
            return entityOrList;
        }

        return await this.collection
            .doc(entityOrList.id.toString())
            .create(schema)
            .then(() => entityOrList);
    }

    public async update(entity: T, context?: Context): Promise<T>;
    public async update(entities: T[], context?: Context): Promise<T[]>;
    public async update(entityOrList: T | T[], context?: Context): Promise<T | T[]> {
        if (Array.isArray(entityOrList)) {
            const session = this.session ?? this.db.driver.batch();

            for (const entity of entityOrList) {
                session.set(this.collection.doc(entity.id.toString()), await this._toJSON(entity, context), {
                    merge: context?.merge,
                });
            }

            if (this.hasSession) {
                return entityOrList;
            }

            return await session.commit().then(() => {
                return entityOrList;
            });
        }

        const schema = await this._toJSON(entityOrList, context);
        if (this.hasSession) {
            this.session!.set(this.collection.doc(entityOrList.id.toString()), schema, { merge: context?.merge });
            return entityOrList;
        }

        return await this.collection
            .doc(entityOrList.id.toString())
            .set(schema, { merge: context?.merge })
            .then(() => entityOrList);
    }

    public async upsert(entity: T, context?: any): Promise<T>;
    public async upsert(entities: T[], context?: any): Promise<T[]>;
    public async upsert(entityOrList: T | T[], context?: Context): Promise<T | T[]> {
        if (Array.isArray(entityOrList)) {
            const session = this.session ?? this.db.driver.batch();

            for (const entity of entityOrList) {
                session.set(this.collection.doc(entity.id.toString()), await this._toJSON(entity, context), {
                    merge: context?.merge,
                });
            }

            if (this.hasSession) {
                return entityOrList;
            }

            return await session.commit().then(() => {
                return entityOrList;
            });
        }

        const schema = await this._toJSON(entityOrList, context);
        if (this.hasSession) {
            this.session!.set(this.collection.doc(entityOrList.id.toString()), schema, { merge: context?.merge });
            return entityOrList;
        }

        return await this.collection
            .doc(entityOrList.id.toString())
            .set(schema, { merge: context?.merge })
            .then(() => entityOrList);
    }

    public async set(
        predicate: Predicate<T>,
        schema: MatchKeysAndValues<T>,
        context?: any,
    ): Promise<{ total: number }> {
        const snapshot = await this._filter(this.collection, { where: predicate }).get();
        if (snapshot.empty) {
            return { total: 0 };
        }

        const mappedSchema: Record<string, any> = {};
        for (const k in schema) {
            mappedSchema[this.mapper.wrapIdentifier(k)] = schema[k as NestedKeyOf<T>];
        }

        const session = this.session ?? this.db.driver.batch();
        for (const doc of snapshot.docs) {
            this.session!.set(doc.ref, mappedSchema, { merge: context?.merge });
        }

        if (this.hasSession) {
            return { total: snapshot.size };
        }

        return await session.commit().then(() => {
            return { total: snapshot.size };
        });
    }

    public async delete(predicate: Predicate<T>): Promise<{ total: number }> {
        const snapshot = await this._filter(this.collection, { where: predicate }).get();
        if (snapshot.empty) {
            return { total: 0 };
        }

        const session = this.session ?? this.db.driver.batch();
        for (const doc of snapshot.docs) {
            this.session!.delete(doc.ref);
        }

        if (this.hasSession) {
            return { total: snapshot.size };
        }

        return await session.commit().then(() => ({ total: snapshot.size }));
    }

    public async deleteById(id: string | number): Promise<boolean>;
    public async deleteById(ids: Array<string | number>): Promise<boolean[]>;
    public async deleteById(ids: string | number | Array<string | number>): Promise<boolean | boolean[]> {
        if (Array.isArray(ids)) {
            const session = this.session ?? this.db.driver.batch();

            for (const id of ids) {
                session.delete(this.collection.doc(id.toString()));
            }

            if (this.hasSession) {
                return ids.map(() => true);
            }

            return await session.commit().then((result) => {
                return result.map((x) => x.writeTime !== null);
            });
        }

        if (this.hasSession) {
            this.session!.delete(this.collection.doc(ids.toString()));
            return true;
        }

        return await this.collection
            .doc(ids.toString())
            .delete()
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
