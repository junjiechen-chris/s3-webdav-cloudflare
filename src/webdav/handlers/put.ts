import { AwsClient } from 'aws4fetch';
import { Env } from '../../config/types';
import { getS3Url } from '../../s3/client';
import { makeResourcePath } from '../../security/validation';
import { invalidateCache, getParentPath } from '../../cache/propfind';

export async function handlePut(request: Request, aws: AwsClient, env: Env, bucket: string): Promise<Response> {
    if (request.url.endsWith('/')) {
        return new Response('Method Not Allowed', { status: 405 });
    }

    let resourcePath = makeResourcePath(request);

    const contentLength = parseInt(request.headers.get('Content-Length') || '0');
    const maxSize = parseInt(env.MAX_FILE_SIZE || '52428800');

    if (contentLength > maxSize) {
        return new Response('Payload Too Large', { status: 413 });
    }

    let dirpath = resourcePath.split('/').slice(0, -1).join('/');
    if (dirpath !== '') {
        try {
            const parentUrl = getS3Url(env, bucket, dirpath + '/');
            const response = await aws.fetch(parentUrl, { method: 'HEAD' });
            
            if (response.status === 404) {
                return new Response('Conflict', { status: 409 });
            }
            
            const resourceType = response.headers.get('x-amz-meta-resourcetype');
            const contentLength = response.headers.get('Content-Length');
            if (resourceType !== '<collection />' && contentLength !== '0') {
                return new Response('Conflict', { status: 409 });
            }
        } catch (error: any) {
            return new Response('Conflict', { status: 409 });
        }
    }

    const url = getS3Url(env, bucket, resourcePath);
    
    const headers: Record<string, string> = {};
    if (request.headers.get('Content-Type')) {
        headers['Content-Type'] = request.headers.get('Content-Type')!;
    }
    if (request.headers.get('Content-Disposition')) {
        headers['Content-Disposition'] = request.headers.get('Content-Disposition')!;
    }
    if (request.headers.get('Content-Language')) {
        headers['Content-Language'] = request.headers.get('Content-Language')!;
    }
    if (request.headers.get('Content-Encoding')) {
        headers['Content-Encoding'] = request.headers.get('Content-Encoding')!;
    }
    if (request.headers.get('Cache-Control')) {
        headers['Cache-Control'] = request.headers.get('Cache-Control')!;
    }

    const s3Request = new Request(url, {
        method: 'PUT',
        body: request.body,
        headers: headers,
    });

    const response = await aws.fetch(s3Request);

    if (!response.ok) {
        throw new Error(`S3 API error: ${response.status} ${response.statusText}`);
    }

    // Invalidate cache for parent directory and the file
    const parentPath = getParentPath(resourcePath);
    await invalidateCache(env.PROPFIND_CACHE, bucket, [parentPath, resourcePath]);

    return new Response('', { status: 201 });
}
