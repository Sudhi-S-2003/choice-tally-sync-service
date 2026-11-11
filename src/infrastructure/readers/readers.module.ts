import { Global, Module } from '@nestjs/common';
import { ContractReadersService } from './contract-readers.service';

@Global()
@Module({
  providers: [ContractReadersService],
  exports: [ContractReadersService],
})
export class ReadersModule {}
