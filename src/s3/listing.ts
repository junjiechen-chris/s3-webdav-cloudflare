import { AwsClient } from 'aws4fetch';
import { Env } from '../config/types';
import { S3Object } from '../config/types';
import { getS3Url } from './client';
import { parseXmlToObjects, parseXmlToFolders } from './xml-parser';

export async function* listAll(
    aws: AwsClient,
    env: Env,
    bucket: string,
    prefix: string,
    isRecursive: boolean = false
) {
    let continuationToken: string | undefined = undefined;
    
    do {
        const params = new URLSearchParams({
            'list-type': '2',
            prefix: prefix,
            ...(isRecursive ? {} : { delimiter: '/' }),
            ...(continuationToken && { 'continuation-token': continuationToken }),
        });

        const url = getS3Url(env, bucket, undefined, params.toString());
        const response = await aws.fetch(url);
        
        if (!response.ok) {
            throw new Error(`S3 API error: ${response.status} ${response.statusText}`);
        }

        const xmlText = await response.text();
        const objects = parseXmlToObjects(xmlText);
        const folders = isRecursive ? [] : parseXmlToFolders(xmlText);

        for (const object of [...folders, ...objects]) {
            if (object.key === prefix && object.size === 0) {
                continue;
            }
            yield object;
        }

        const truncatedMatch = /<IsTruncated>(.*?)<\/IsTruncated>/.exec(xmlText);
        const isTruncated = truncatedMatch?.[1] === 'true';
        
        if (isTruncated) {
            const tokenMatch = /<NextContinuationToken>(.*?)<\/NextContinuationToken>/.exec(xmlText);
            continuationToken = tokenMatch?.[1];
        } else {
            continuationToken = undefined;
        }
    } while (continuationToken);
}
