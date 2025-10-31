import { AwsClient } from 'aws4fetch';
import { Env } from '../../config/types';
import { getS3Url } from '../../s3/client';
import { DAV_CLASS } from '../constants';
import { makeResourcePath } from '../../security/validation';

export async function handleHead(request: Request, aws: AwsClient, env: Env, bucket: string): Promise<Response> {
    let resourcePath = makeResourcePath(request);
    
    try {
        const url = getS3Url(env, bucket, resourcePath);
        const response = await aws.fetch(url, { method: 'HEAD' });
        
        if (!response.ok) {
            return new Response(null, { status: response.status, statusText: response.statusText });
        }

        const headers = new Headers(response.headers);
        headers.set('DAV', DAV_CLASS);
        headers.set('MS-Author-Via', 'DAV');

        return new Response(null, {
            status: response.status,
            statusText: response.statusText,
            headers: headers,
        });
    } catch (e: any) {
        return new Response('Internal Server Error', { status: 500 });
    }
}
