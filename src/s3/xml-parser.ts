import { S3Object } from '../config/types';

export function parseXmlToObjects(xmlText: string): S3Object[] {
    const objects: S3Object[] = [];
    const contentRegex = /<Contents>(.*?)<\/Contents>/gs;
    let match;

    while ((match = contentRegex.exec(xmlText)) !== null) {
        const contentXml = match[1];
        
        const keyMatch = /<Key>(.*?)<\/Key>/.exec(contentXml);
        const sizeMatch = /<Size>(.*?)<\/Size>/.exec(contentXml);
        const lastModifiedMatch = /<LastModified>(.*?)<\/LastModified>/.exec(contentXml);
        const etagMatch = /<ETag>(.*?)<\/ETag>/.exec(contentXml);

        if (keyMatch) {
            objects.push({
                key: keyMatch[1],
                size: parseInt(sizeMatch?.[1] || '0'),
                lastModified: new Date(lastModifiedMatch?.[1] || ''),
                etag: etagMatch?.[1]?.replace(/"/g, '') || '',
                metadata: {},
            });
        }
    }

    return objects;
}

export function parseXmlToFolders(xmlText: string): S3Object[] {
    const folders: S3Object[] = [];
    const prefixRegex = /<CommonPrefixes><Prefix>(.*?)<\/Prefix><\/CommonPrefixes>/g;
    let match;

    while ((match = prefixRegex.exec(xmlText)) !== null) {
        const key = match[1];
        folders.push({
            key: key,
            size: 0,
            lastModified: new Date(),
            etag: '',
            metadata: {
                resourcetype: '<collection />',
            },
        });
    }
    return folders;
}
