import { AwsClient } from 'aws4fetch';
import { Env } from '../../config/types';
import { getS3Url } from '../../s3/client';
import { listAll } from '../../s3/listing';
import { makeResourcePath } from '../../security/validation';
import { escapeXml } from '../../utils/xml';
import { invalidateCache, getParentPath } from '../../cache/propfind';

export async function handleDelete(request: Request, aws: AwsClient, env: Env, bucket: string): Promise<Response> {
    let resourcePath = makeResourcePath(request);

    if (resourcePath === '') {
        return new Response('Method Not Allowed', { status: 405 });
    }

    try {
        const headUrl = getS3Url(env, bucket, resourcePath);
        const headResponse = await aws.fetch(headUrl, { method: 'HEAD' });

        if (headResponse.status === 404) {
            if (!resourcePath.endsWith('/')) {
                const headUrlFolder = getS3Url(env, bucket, resourcePath + '/');
                const headResponseFolder = await aws.fetch(headUrlFolder, { method: 'HEAD' });
                if (headResponseFolder.status === 404) {
                   return new Response('Not Found', { status: 404 });
                }
                resourcePath += '/';
                return await handleDelete(new Request(request.url + '/', request), aws, env, bucket);
            }
            return new Response('Not Found', { status: 404 });
        }

        const deleteUrl = getS3Url(env, bucket, resourcePath);
        const deleteResponse = await aws.fetch(deleteUrl, { method: 'DELETE' });

        if (!deleteResponse.ok) {
            throw new Error(`S3 API error: ${deleteResponse.status} ${deleteResponse.statusText}`);
        }

        const resourceType = headResponse.headers.get('x-amz-meta-resourcetype');
        if (resourceType !== '<collection />' && !resourcePath.endsWith('/')) {
            return new Response(null, { status: 204 });
        }

        const objectsToDelete: string[] = [];
        const prefix = resourcePath.endsWith('/') ? resourcePath : resourcePath + '/';
        
        for await (const object of listAll(aws, env, bucket, prefix, true)) {
            objectsToDelete.push(object.key);
        }

        if (objectsToDelete.length > 0) {
            for (let i = 0; i < objectsToDelete.length; i += 1000) {
                const batch = objectsToDelete.slice(i, i + 1000);
                const deleteXml = `<?xml version="1.0" encoding="UTF-8"?>
<Delete>
    <Quiet>true</Quiet>
    ${batch.map(key => `<Object><Key>${escapeXml(key)}</Key></Object>`).join('')}
</Delete>`;

                const batchDeleteUrl = getS3Url(env, bucket, undefined, 'delete');
                const batchResponse = await aws.fetch(batchDeleteUrl, {
                    method: 'POST',
                    body: deleteXml,
                    headers: { 'Content-Type': 'application/xml' },
                });

                if (!batchResponse.ok) {
                    console.error(`S3 Batch Delete error: ${batchResponse.status} ${await batchResponse.text()}`);
                }
            }
        }

        // Invalidate cache for parent directory and the deleted resource
        const parentPath = getParentPath(resourcePath);
        await invalidateCache(env.PROPFIND_CACHE, bucket, [parentPath, resourcePath]);

        return new Response(null, { status: 204 });
    } catch (error: any) {
        if (error.message.includes('404')) {
            return new Response('Not Found', { status: 404 });
        }
        throw error;
    }
}
