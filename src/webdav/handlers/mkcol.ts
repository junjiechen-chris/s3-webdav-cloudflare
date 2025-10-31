import { AwsClient } from 'aws4fetch';
import { Env } from '../../config/types';
import { getS3Url } from '../../s3/client';
import { makeResourcePath } from '../../security/validation';
import { invalidateCache, getParentPath } from '../../cache/propfind';

export async function handleMkcol(request: Request, aws: AwsClient, env: Env, bucket: string): Promise<Response> {
    let resourcePath = makeResourcePath(request);
    
    if (!resourcePath.endsWith('/')) {
        resourcePath += '/';
    }

    try {
        const url = getS3Url(env, bucket, resourcePath);
        const response = await aws.fetch(url, { method: 'HEAD' });
        
        if (response.ok) {
            return new Response('Method Not Allowed', { status: 405 });
        }
    } catch (error: any) {
        // Object doesn't exist, which is what we want
    }

    let parentDir = resourcePath.split('/').slice(0, -2).join('/');
    if (parentDir !== '') {
        parentDir += '/';
        try {
            const parentUrl = getS3Url(env, bucket, parentDir);
            const parentResponse = await aws.fetch(parentUrl, { method: 'HEAD' });
            
            if (parentResponse.status === 404) {
                return new Response('Conflict', { status: 409 });
            }
            const parentType = parentResponse.headers.get('x-amz-meta-resourcetype');
            if (parentType !== '<collection />' && parentResponse.headers.get('Content-Length') !== '0') {
                return new Response('Conflict', { status: 409 });
            }
        } catch (error: any) {
            return new Response('Conflict', { status: 409 });
        }
    }

    const url = getS3Url(env, bucket, resourcePath);
    const headers: Record<string, string> = {
        'x-amz-meta-resourcetype': '<collection />',
        'Content-Type': 'application/x-directory',
    };

    const response = await aws.fetch(url, {
        method: 'PUT',
        body: "",
        headers,
    });

    if (!response.ok) {
        throw new Error(`S3 API error: ${response.status} ${response.statusText}`);
    }

    // Invalidate cache for parent directory and the new collection
    const parentPath = getParentPath(resourcePath);
    await invalidateCache(env.PROPFIND_CACHE, bucket, [parentPath, resourcePath]);

    return new Response('', { status: 201 });
}
