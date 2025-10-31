import { AwsClient } from 'aws4fetch';
import { Env } from '../config/types';

export function createS3Client(env: Env): AwsClient {
    return new AwsClient({
        accessKeyId: env.S3_ACCESS_KEY_ID,
        secretAccessKey: env.S3_SECRET_ACCESS_KEY,
        region: env.S3_REGION,
        service: 's3',
    });
}

export function getS3Url(env: Env, bucket: string, key?: string, queryParams?: string): string {
    const baseUrl = env.S3_ENDPOINT || `https://s3.${env.S3_REGION}.amazonaws.com`;
    const pathStyle = !!env.S3_ENDPOINT; // Use path-style for custom endpoints
    
    if (pathStyle) {
        // Path-style: https://endpoint/bucket/key
        const path = key ? `/${bucket}/${key}` : `/${bucket}`;
        return `${baseUrl}${path}${queryParams ? `?${queryParams}` : ''}`;
    } else {
        // Virtual-hosted style: https://bucket.s3.region.amazonaws.com/key
        const host = `${bucket}.s3.${env.S3_REGION}.amazonaws.com`;
        const path = key ? `/${key}` : '/';
        return `https://${host}${path}${queryParams ? `?${queryParams}` : ''}`;
    }
}
