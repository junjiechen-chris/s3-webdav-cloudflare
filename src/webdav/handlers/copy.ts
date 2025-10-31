import { AwsClient } from 'aws4fetch';
import { Env } from '../../config/types';
import { getS3Url } from '../../s3/client';
import { listAll } from '../../s3/listing';
import { makeResourcePath } from '../../security/validation';
import { invalidateCache, getParentPath } from '../../cache/propfind';

export async function handleCopy(request: Request, aws: AwsClient, env: Env, bucket: string): Promise<Response> {
    let resourcePath = makeResourcePath(request);
    let dontOverwrite = request.headers.get('Overwrite') === 'F';
    let destinationHeader = request.headers.get('Destination');
    if (destinationHeader === null) {
        return new Response('Bad Request', { status: 400 });
    }
    let destination = new URL(destinationHeader).pathname;
    if (destination.startsWith('/')) {
        destination = destination.slice(1);
    }
    
    let destinationParent = destination.split('/').slice(0, -1).join('/');
    if (destinationParent !== '') {
        destinationParent += '/';
        try {
            const parentUrl = getS3Url(env, bucket, destinationParent);
            const parentResponse = await aws.fetch(parentUrl, { method: 'HEAD' });
            
            if (parentResponse.status === 404) {
                return new Response('Conflict', { status: 409 });
            }
        } catch (error: any) {
            return new Response('Conflict', { status: 409 });
        }
    }

    let destinationExists = false;
    try {
        const destUrl = getS3Url(env, bucket, destination);
        const destResponse = await aws.fetch(destUrl, { method: 'HEAD' });
        
        if (destResponse.ok) {
            destinationExists = true;
            if (dontOverwrite) {
                return new Response('Precondition Failed', { status: 412 });
            }
        }
    } catch (error: any) {
        // Destination doesn't exist
    }

    try {
        const sourceUrl = getS3Url(env, bucket, resourcePath);
        const sourceResponse = await aws.fetch(sourceUrl, { method: 'HEAD' });

        if (sourceResponse.status === 404) {
            return new Response('Not Found', { status: 404 });
        }

        let isDir = sourceResponse.headers.get('x-amz-meta-resourcetype') === '<collection />' || resourcePath.endsWith('/');
        const sourceKey = `/${bucket}/${resourcePath}`;

        if (isDir) {
            let depth = request.headers.get('Depth') ?? 'infinity';
            if (depth !== 'infinity') {
                return new Response('Bad Request: Depth must be "infinity" for collection COPY', { status: 400 });
            }
            
            if (!resourcePath.endsWith('/')) resourcePath += '/';
            if (!destination.endsWith('/')) destination += '/';

            const copy = async (objectKey: string) => {
                let target = destination + objectKey.slice(resourcePath.length);
                
                const copyUrl = getS3Url(env, bucket, target);
                const copyResponse = await aws.fetch(copyUrl, {
                    method: 'PUT',
                    headers: {
                        'x-amz-copy-source': `/${bucket}/${objectKey}`,
                    },
                });
                
                if (!copyResponse.ok) {
                    throw new Error(`S3 copy error: ${copyResponse.status}`);
                }
            };

            let promiseArray: Promise<any>[] = [];
            for await (let object of listAll(aws, env, bucket, resourcePath, true)) {
                promiseArray.push(copy(object.key));
            }
            
            const copyDirUrl = getS3Url(env, bucket, destination);
            const sourceDirKey = `/${bucket}/${resourcePath}`;
            promiseArray.push(aws.fetch(copyDirUrl, {
                method: 'PUT',
                headers: {
                    'x-amz-copy-source': sourceDirKey,
                },
            }));

            await Promise.all(promiseArray);

            // Invalidate cache for source and destination parents and items
            const sourceParent = getParentPath(resourcePath);
            const destParent = getParentPath(destination);
            await invalidateCache(env.PROPFIND_CACHE, bucket, [sourceParent, resourcePath, destParent, destination]);
            
            return new Response(destinationExists ? null : '', { 
                status: destinationExists ? 204 : 201 
            });

        } else {
            const copyUrl = getS3Url(env, bucket, destination);
            const copyResponse = await aws.fetch(copyUrl, {
                method: 'PUT',
                headers: {
                    'x-amz-copy-source': sourceKey,
                },
            });
            
            if (!copyResponse.ok) {
                throw new Error(`S3 copy error: ${copyResponse.status}`);
            }

            // Invalidate cache for destination parent and item
            const destParent = getParentPath(destination);
            await invalidateCache(env.PROPFIND_CACHE, bucket, [destParent, destination]);
            
            return new Response(destinationExists ? null : '', { 
                status: destinationExists ? 204 : 201 
            });
        }
    } catch (error: any) {
        if (error.message.includes('404')) {
            return new Response('Not Found', { status: 404 });
        }
        throw error;
    }
}
