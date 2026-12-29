import { Utility } from "../../utility/utility";
import { IUploadContext } from "../interface/interfaces";
import { AbstractBackendService } from "./backend-abstract-base";
import AdmZip from "adm-zip";
import { Core } from "nodets-ms-core";
import { Readable } from "stream";
import stream from 'stream';
import { environment } from "../../environment/environment";
import QueryStream from "pg-query-stream";
import { DatabaseError, QueryConfig, QueryResult } from "pg";
import dbClient from "../../database/data-source";
import { PostgresError } from "../../constants/pg-error-constants";
import { UndefinedColumnDbException, QuerySyntaxErrorDbException, UndefinedFunctionDbException, AmbiguousColumnDbException } from "../../exceptions/db/database-exceptions";

/** Options for process_upload_dataset. */
export interface IProcessUploadOptions {
    /**
     * Cursors that return one JSON document rather than GeoJSON features, mapped to
     * the file name they are written to in the job's zip — e.g. the union's run
     * report: { report: "union_report.json" }.
     */
    jsonOutputs?: Record<string, string>;
    /**
     * When set, every GeoJSON file is written with this `$schema`, replacing the
     * value stored on the dataset. Union uses this to stamp the newer of the two
     * input schemas onto the output.
     */
    schemaUrl?: string;
}

export abstract class AbstractOSWBackendRequest extends AbstractBackendService {

    /**
     * Uploads a stream to an Azure Blob storage container.
     * 
     * @param stream - The stream to upload.
     * @param blobDetails - The details of the Azure Blob storage container.
     * @param fileName - The name of the file to create in the container.
     */
    async uploadStreamToAzureBlob(stream: Readable, blobDetails: any, fileName: string) {
        const client = Core.getStorageClient();
        const container = await client?.getContainer(blobDetails.containerName);
        const file = container?.createFile(`${blobDetails.filePath}/${fileName}`, "application/json");
        blobDetails.remoteUrls.push(file?.remoteUrl);
        await file?.uploadStream(stream);
    }

    /**
     * Uploads a JSON document to Azure Blob storage as <fileName>.
     */
    async uploadJsonToAzureBlob(value: unknown, blobDetails: any, fileName: string) {
        const jsonStream = new Readable({ read() { } });
        jsonStream.push(JSON.stringify(value, null, 2));
        jsonStream.push(null);
        await this.uploadStreamToAzureBlob(jsonStream, blobDetails, fileName);
    }

    /**
    * Zips the files specified in the upload context and uploads the zip archive to Azure Blob Storage.
    * @param uploadContext - The upload context containing the remote URLs of the files to be zipped.
    * @throws Error if the storage client is not configured.
    */
    public async zipStream(uploadContext: IUploadContext) {
        // Create a new instance of AdmZip
        const zip = new AdmZip();
        const storageClient = Core.getStorageClient();

        if (!storageClient) {
            throw new Error("Storage not configured");
        }

        const addFileToZip = async (url: string) => {
            const fileEntity = await storageClient.getFileFromUrl(url);
            const fileBuffer = await Utility.stream2buffer(await fileEntity.getStream());
            zip.addFile(url.split('/').pop()!, fileBuffer);
        };

        await Promise.all(uploadContext.remoteUrls.map(addFileToZip));

        // Prepare the zip archive
        const zipBuffer = zip.toBuffer();

        // Create a readable stream from the zip buffer
        const readStream = new stream.PassThrough();
        readStream.end(zipBuffer);

        await this.uploadStreamToAzureBlob(readStream, uploadContext, uploadContext.outputFileName ?? 'data.zip');
        uploadContext.zipUrl = uploadContext.remoteUrls.pop() as string;
    }

    /**
 * Handles the end event and performs necessary operations.
 * @param dataObject - The data object.
 * @param uploadContext - The upload context.
 * @param message - The message object.
 */
    public async handleStreamEndEvent(dataObject: any, file_name: string) {

        dataObject[file_name].stream.push("]}");
        dataObject[file_name].stream.push(null);

        console.log(`Finished streaming ${file_name}`);
    }

    /**
     * Zips and uploads the data to Azure Blob Storage.
     * @param uploadContext - The upload context.
     * @param message - The message object.
     */
    public async zipAndUpload(uploadContext: IUploadContext, message: any) {
        return new Promise(async (resolve, reject) => {
            await Utility.sleep(5000);
            //Verify if atlease one file is uploaded
            if (uploadContext.remoteUrls.length == 0) {
                await Utility.publishMessage(message, true, 'No data found for given prarameters.');
                return resolve(true);
            }
            await Utility.sleep(15000);
            this.zipStream(uploadContext).then(async () => {
                console.log('Zip file uploaded.');
                message.data.file_upload_path = uploadContext.zipUrl;
                await Utility.publishMessage(message, true, 'Dataset uploaded successfully!');
                resolve(true);
            }).catch(async (error) => {
                console.error('Error zipping data:', error);
                await Utility.publishMessage(message, false, 'Error zipping data');
                resolve(true);
            });
        });
    }
    /**
     * Handles the data event.
     *
     * @param data - The data object.
     * @param dataObject - The data object to be updated.
     * @param uploadContext - The upload context.
     */
    public async handleStreamDataEvent(data: any, file_name: string, dataObject: any, uploadContext: IUploadContext) {
        return new Promise(async (resolve, reject) => {
            try {
                dataObject[file_name].stream.push(`${dataObject[file_name].firstFlag ? dataObject[file_name].constJson : ","}${JSON.stringify(data["feature"])}`);

                if (dataObject[file_name].firstFlag) {
                    dataObject[file_name].firstFlag = false;

                    await this.uploadStreamToAzureBlob(dataObject[file_name].stream, uploadContext, `osw.${file_name}s.geojson`);
                    console.log(`Uploaded ${file_name} to Storage`);
                    resolve(true);
                }
            } catch (error) {
                console.error('Error streaming data:', error);
                reject(`Error streaming data:, ${error}`);
            }
        });
    }

    private buildAdditionalInfo(info: any, schemaUrl?: string): string {
        const jsonParts: string[] = [];
        if (info) {
            Object.keys(info).forEach((key: any) => {
                if (schemaUrl && key === '$schema') return;
                const data = this.getData(info?.[key]);
                jsonParts.push(data && data != "" ? `"${key}": ${data},` : '');
            });
        }
        if (schemaUrl)
            jsonParts.push(`"$schema": "${schemaUrl}",`);
        else if (!jsonParts.toString().includes('$schema'))
            jsonParts.push(`"$schema": "${environment.oswSchemaUrl}",`);

        jsonParts.push('"type": "FeatureCollection", "features": [');

        return `{ ${jsonParts.join(' ').trimStart()} `;
    }

    private getData(data: any): string {
        return data && data != '' ? JSON.stringify(data) : "";
    }


    async process_upload_dataset(tdei_dataset_id: string, uploadContext: IUploadContext, message: any, queryConfig: QueryConfig,
        options: IProcessUploadOptions = {}) {
        return new Promise(async (resolve, reject) => {
            let databaseClient: any = null;
            try {
                databaseClient = await dbClient.getDbClient();
                await databaseClient.query('BEGIN');
                //Get dataset details
                const datasetQuery = {
                    text: 'SELECT event_info as edge, node_info as node, zone_info as zone, ext_point_info as point, ext_line_info as line, ext_polygon_info as polygon FROM content.dataset WHERE tdei_dataset_id = $1 limit 1',
                    values: [tdei_dataset_id],
                }
                const datasetResult = await databaseClient.query(datasetQuery);
                //Get dataset extension details
                const datasetExtensionQuery = {
                    text: 'SELECT file_meta, name FROM content.extension_file WHERE tdei_dataset_id = $1',
                    values: [tdei_dataset_id],
                }
                const datasetExtensionResult = await databaseClient.query(datasetExtensionQuery);

                //Build file metadata
                let dataObject: any = [];
                datasetResult.rows.forEach((row: any) => {
                    Object.keys(row).forEach((key: any) => {
                        dataObject[key] = {
                            constJson: this.buildAdditionalInfo(row[key], options.schemaUrl),
                            stream: new Readable({ read() { } }),
                            firstFlag: true
                            // file_prefix: `${key}s` // Edges , Nodes, Zones to be used as file name for OSW compatibility
                        };
                    });
                });
                datasetExtensionResult.rows.forEach((row: any) => {
                    dataObject[row["name"]] = {
                        constJson: this.buildAdditionalInfo(row["file_meta"], options.schemaUrl),
                        stream: new Readable({ read() { } }),
                        firstFlag: true
                    };
                });

                const result: QueryResult = await databaseClient.query(queryConfig);
                // Execute the query
                let success = true;
                for (const row of result.rows) {
                    const { file_name, cursor_ref } = row;

                    // A cursor holding one JSON document (e.g. the union's report): write it as-is
                    const jsonFileName = options.jsonOutputs?.[file_name];
                    if (jsonFileName) {
                        const jsonResult: QueryResult = await databaseClient.query(`FETCH ALL FROM "${cursor_ref}"`);
                        const values = jsonResult.rows.map((r: any) => Object.values(r)[0]);
                        await this.uploadJsonToAzureBlob(values.length === 1 ? values[0] : values, uploadContext, jsonFileName);
                        await databaseClient.query(`CLOSE "${cursor_ref}"`);
                        console.log(`Uploaded ${file_name} to Storage as ${jsonFileName}`);
                        continue;
                    }

                    // An output this dataset has no file metadata for cannot be written as OSW: skip it
                    if (!dataObject[file_name]) {
                        console.warn(`Skipping output '${file_name}': no OSW file for it in dataset ${tdei_dataset_id}`);
                        await databaseClient.query(`CLOSE "${cursor_ref}"`);
                        continue;
                    }

                    // Stream the cursor's data
                    const query = new QueryStream(`FETCH ALL FROM "${cursor_ref}"`);
                    const stream = await dbClient.queryStream(databaseClient, query);

                    stream.on('data', async (data: any) => {
                        try {
                            await this.handleStreamDataEvent(data, file_name, dataObject, uploadContext);
                        } catch (error) {
                            stream.destroy();
                            reject(`Error streaming data: ${error}`);
                        }
                    });

                    try {
                        await new Promise((resolveCur, rejectCur) => {
                            // Event listener for end event
                            stream.on('end', async () => {
                                resolveCur(await this.handleStreamEndEvent(dataObject, file_name));
                            });

                            // Event listener for error event
                            stream.on('error', async (error: any) => {
                                console.error('Error streaming data:', error);
                                await Utility.publishMessage(message, false, 'Error streaming data');
                                stream.destroy();
                                rejectCur(error);
                            });
                        });
                    } catch (error) {
                        success = false;
                        break;
                    }

                    // Close the cursor
                    await databaseClient.query(`CLOSE "${cursor_ref}"`);
                }

                // Commit the transaction
                await databaseClient.query('COMMIT');

                if (success)
                    await this.zipAndUpload(uploadContext, message);
                resolve(true);
            } catch (error) {
                console.error('Error executing query:', error);
                // never hand a client in an aborted transaction back to the pool
                if (databaseClient) {
                    try {
                        await databaseClient.query('ROLLBACK');
                    } catch (rollbackError) {
                        console.error('Rollback failed:', rollbackError);
                    }
                }
                if (error instanceof DatabaseError) {
                    const dbError = error as DatabaseError;
                    // Clean up error message
                    let message = dbError.message.replace(/source\./g, '');
                    message = message.replace(/target\./g, '');
                    switch (dbError.code) {
                        case PostgresError.UNDEFINED_COLUMN:
                            console.error(`Syntax error in SQL: ${dbError.message}`);
                            return reject(new UndefinedColumnDbException(`Undefined column: ${message}`));
                        case PostgresError.SYNTAX_ERROR:
                            console.error(`Syntax error in SQL: ${dbError.message}`);
                            return reject(new QuerySyntaxErrorDbException(`Query syntax error: ${message}`));
                        case PostgresError.UNDEFINED_FUNCTION:
                            console.error(`Undefined function in SQL: ${dbError.message}`);
                            return reject(new UndefinedFunctionDbException(`Undefined function error: ${message}`));
                        case PostgresError.AMBIGUOUS_COLUMN:
                            console.error(`Ambiguous column in SQL: ${dbError.message}`);
                            return reject(new AmbiguousColumnDbException(`Ambiguous column error: ${message}`));
                        default:
                            console.error('Unhandled database error:', dbError);
                            break;
                    }
                } else {
                    console.error('Error executing query:', error);
                }
                reject(error);
            } finally {
                // Always release the database connection
                if (databaseClient) {
                    await dbClient.releaseDbClient(databaseClient);
                }
            }
        });
    }
}
