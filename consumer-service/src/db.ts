import { Pool } from 'pg';
import { config } from './config';

export function createPool(connectionString: string, max = 20): Pool {
  return new Pool({ connectionString, max });
}

export const pool = createPool(config.databaseUrl);
