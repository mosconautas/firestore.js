import { MapperBase } from "@mosconautas/data";

export abstract class FirestoreMapper<T extends object, S extends object> extends MapperBase<T, S> {}
