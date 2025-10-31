export interface Env {
    // S3 configuration
    S3_ACCESS_KEY_ID: string;
    S3_SECRET_ACCESS_KEY: string;
    S3_REGION: string;
    S3_BUCKET: string;
    S3_ENDPOINT?: string; // Optional for custom S3-compatible endpoints

    // Variables defined in the "Environment Variables" section of the Wrangler CLI or dashboard
    USERNAME: string;
    PASSWORD: string;
    
    // Security configuration
    ALLOWED_ORIGINS?: string; // Comma-separated list of allowed origins
    MAX_FILE_SIZE?: string; // Maximum file size in bytes (default: 50MB)

    // KV Namespace bindings
    RATE_LIMIT: KVNamespace;
    PROPFIND_CACHE: KVNamespace;
}

export interface S3Object {
    key: string;
    size: number;
    lastModified: Date;
    etag: string;
    contentType?: string;
    contentDisposition?: string;
    contentLanguage?: string;
    contentEncoding?: string;
    cacheControl?: string;
    metadata?: Record<string, string>;
}

export type DavProperties = {
    creationdate: string | undefined;
    displayname: string | undefined;
    getcontentlanguage: string | undefined;
    getcontentlength: string | undefined;
    getcontenttype: string | undefined;
    getetag: string | undefined;
    getlastmodified: string | undefined;
    resourcetype: string;
};
