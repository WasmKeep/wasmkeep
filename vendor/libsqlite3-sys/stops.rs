// The changes made to `sqlite3/sqlite3.c`, which is upstream's byte for byte:
// each is a text of it, found exactly once, and what takes its place. A text
// that is not there (a new SQLite) fails the build.
// `WASMKEEP_UPSTREAM_SQLITE=1` builds without them.
//
// Upstream asks the progress handler, and looks at the interrupt flag, only
// where a loop turns and where a row is returned. Here before an opcode, every
// `nProgressOps` of them whichever they are, one on a large value counting for
// more; in a sort, in memory and where it reads its file back; for each page of
// a `count(*)`, and every 64 pages that a cleared or dropped table gives back;
// in JSON, for each 64 KiB read, looked through, changed or written; in the
// words of a text that fts5 and fts4 index, their hash table and its sort; in a
// long format of `printf`; where a view's text is copied into a query being
// prepared (as one is folded into the query, the host's authorizer is asked,
// and looks); in the calls whose time grows with the square of their input
// (`json_patch`, fts5's `highlight` and `snippet`); and in those that go
// through a large value once for each argument (`max`, `concat`, `json_extract`
// and its like).
//
// Memory is freed without a look: a stop would leak it. A sort of millions of
// rows and a hash table of millions of words take longest, about a tenth of
// the time that filled them (fts4, a third).

/// The SQLite that the changes were read against. Another one fails the
/// build: a text can still be there, and the code around it be another.
/// Read each place again, run SQLite's own tests on the result, then put
/// the new one here.
const SOURCE_ID: &str =
    "2026-10-16 14:45:20 555e07ef33f69a0957d24d8e555b702464a131d6f1607f4c3c1e4551e8e6ca76";

/// What the last four digits of the source id become, as SQLite asks of an
/// edited copy. The host checks it as it starts (`wasmkeep_storage::check_sqlite`):
/// a build with another SQLite is not to go unnoticed.
const MARK: &str = "alt2";

const STOPS: &[(&str, &str)] = &[
    // Whether the running statement must stop.
    (
        "SQLITE_PRIVATE void sqlite3SystemError(sqlite3*,int);\n",
        "SQLITE_PRIVATE void sqlite3SystemError(sqlite3*,int);
static int sqlite3Stopped(sqlite3*);
/* Kept out of the way of small values, which are most of them */
#if defined(__GNUC__)
# define RARELY(X) __builtin_expect(!!(X),0)
#else
# define RARELY(X) (X)
#endif
/* A text or a blob of which one turn of a loop is worth a look */
#define IS_LARGE(P) \\
  (((P)->flags & (MEM_Str|MEM_Blob))!=0 && (P)->n>=65536)\n",
    ),
    (
        "SQLITE_PRIVATE void sqlite3SystemError(sqlite3 *db, int rc){\n",
        "static int sqlite3Stopped(sqlite3 *db){
  return AtomicLoad(&db->u1.isInterrupted)
      || (db->xProgress!=0 && db->xProgress(db->pProgressArg));
}
SQLITE_PRIVATE void sqlite3SystemError(sqlite3 *db, int rc){\n",
    ),
    // sqlite3VdbeExec: before an opcode runs, one count down for the steps,
    // the handler and the interrupt flag, in place of a look where a loop
    // turns and one at the return, which could answer a statement as
    // interrupted once it had committed. A stop is as an error raised by the
    // opcode: a statement that writes has its transaction rolled back
    // (`sqlite3VdbeHalt`).
    (
        "  u64 nProgressLimit;        /* Invoke xProgress() when nVmStep reaches this */\n",
        "  u32 nPeriod = 100;         /* Steps between two calls of sqlite3Stopped() */
  u32 nSet;                  /* What nLeft was last set to */
  u32 nLeft;                 /* Steps before the next call */\n",
    ),
    // What a step did to a large value counts as a step for each 64 KiB.
    (
        "# define UPDATE_MAX_BLOBSIZE(P)
#endif
",
        "# define UPDATE_MAX_BLOBSIZE(P)
#endif
#define COUNT_SIZE(N) \\
  if( RARELY((N)>=65536) ){ \\
    u32 nStep = (u32)(N)>>16; \\
    nLeft = nLeft>nStep ? nLeft-nStep : 1; \\
  }
#define COUNT_BYTES(P) \\
  if( RARELY(((P)->flags & (MEM_Str|MEM_Blob))!=0) ) COUNT_SIZE((P)->n)
",
    ),
    (
        "  REGISTER_TRACE(pOp->p3, pOut);
  UPDATE_MAX_BLOBSIZE(pOut);
  break;
}

/* Opcode: ClrSubtype",
        "  COUNT_BYTES(pOut);
  REGISTER_TRACE(pOp->p3, pOut);
  UPDATE_MAX_BLOBSIZE(pOut);
  break;
}

/* Opcode: ClrSubtype",
    ),
    (
        "  memcpy(&pOut->z[pIn2->n], pIn1->z, pIn1->n);
",
        "  memcpy(&pOut->z[pIn2->n], pIn1->z, pIn1->n);
  COUNT_BYTES(pIn1);
  COUNT_BYTES(pIn2);
",
    ),
    (
        "  pIn1->flags = flags1;

  VdbeBranchTaken(res2!=0,",
        "  pIn1->flags = flags1;
  COUNT_BYTES(pIn1);
  COUNT_BYTES(pIn3);

  VdbeBranchTaken(res2!=0,",
    ),
    (
        "  (*pCtx->pFunc->xSFunc)(pCtx, pCtx->argc, pCtx->argv);/* IMP: R-24505-23230 */
",
        "  if( pCtx->argc>0 ) COUNT_BYTES(pCtx->argv[0]);
  (*pCtx->pFunc->xSFunc)(pCtx, pCtx->argc, pCtx->argv);/* IMP: R-24505-23230 */
",
    ),
    // A number or a truth read from a text, up to three times for each side
    // of an arithmetic operator, which looks between them. Counted before, as
    // the register can hold the number alone after.
    (
        "    type1 = numericType(pIn1);
    type2 = numericType(pIn2);
",
        "    COUNT_BYTES(pIn1);
    COUNT_BYTES(pIn2);
    type1 = numericType(pIn1);
    type2 = numericType(pIn2);
    if( nLeft==1 && sqlite3Stopped(db) ){
      rc = SQLITE_INTERRUPT;
      goto abort_due_to_error;
    }
",
    ),
    (
        "        iA = sqlite3VdbeIntValue(pIn1);
        iB = sqlite3VdbeIntValue(pIn2);
",
        "        if( nLeft==1 && sqlite3Stopped(db) ){
          rc = SQLITE_INTERRUPT;
          goto abort_due_to_error;
        }
        iA = sqlite3VdbeIntValue(pIn1);
        iB = sqlite3VdbeIntValue(pIn2);
",
    ),
    (
        "    iCompare = sqlite3MemCompare(&aMem[p1+idx], &aMem[p2+idx], pColl);
",
        "    iCompare = sqlite3MemCompare(&aMem[p1+idx], &aMem[p2+idx], pColl);
    COUNT_BYTES(&aMem[p1+idx]);
",
    ),
    (
        "  iA = sqlite3VdbeIntValue(pIn2);
",
        "  COUNT_BYTES(pIn1);
  COUNT_BYTES(pIn2);
  iA = sqlite3VdbeIntValue(pIn2);
",
    ),
    (
        "    pOut->u.i = ~sqlite3VdbeIntValue(pIn1);
",
        "    COUNT_BYTES(pIn1);
    pOut->u.i = ~sqlite3VdbeIntValue(pIn1);
",
    ),
    (
        "  rc = sqlite3VdbeMemCast(pIn1, pOp->p2, encoding);
",
        "  COUNT_BYTES(pIn1);
  rc = sqlite3VdbeMemCast(pIn1, pOp->p2, encoding);
",
    ),
    (
        "  v1 = sqlite3VdbeBooleanValue(&aMem[pOp->p1], 2);
",
        "  COUNT_BYTES(&aMem[pOp->p1]);
  COUNT_BYTES(&aMem[pOp->p2]);
  v1 = sqlite3VdbeBooleanValue(&aMem[pOp->p1], 2);
",
    ),
    (
        "  assert( pOp->p3==0 || pOp->p3==1 );
  sqlite3VdbeMemSetInt64(&aMem[pOp->p2],
",
        "  COUNT_BYTES(&aMem[pOp->p1]);
  assert( pOp->p3==0 || pOp->p3==1 );
  sqlite3VdbeMemSetInt64(&aMem[pOp->p2],
",
    ),
    (
        "    sqlite3VdbeMemSetInt64(pOut, !sqlite3VdbeBooleanValue(pIn1,0));
",
        "    COUNT_BYTES(pIn1);
    sqlite3VdbeMemSetInt64(pOut, !sqlite3VdbeBooleanValue(pIn1,0));
",
    ),
    (
        "  c = sqlite3VdbeBooleanValue(&aMem[pOp->p1], pOp->p3);
",
        "  COUNT_BYTES(&aMem[pOp->p1]);
  c = sqlite3VdbeBooleanValue(&aMem[pOp->p1], pOp->p3);
",
    ),
    (
        "  c = !sqlite3VdbeBooleanValue(&aMem[pOp->p1], !pOp->p3);
",
        "  COUNT_BYTES(&aMem[pOp->p1]);
  c = !sqlite3VdbeBooleanValue(&aMem[pOp->p1], !pOp->p3);
",
    ),
    (
        "      applyAffinity(pIn1, SQLITE_AFF_NUMERIC, encoding);
",
        "      COUNT_BYTES(pIn1);
      applyAffinity(pIn1, SQLITE_AFF_NUMERIC, encoding);
",
    ),
    (
        "    applyAffinity(pIn1, zAffinity[0], encoding);
",
        "    COUNT_BYTES(pIn1);
    applyAffinity(pIn1, zAffinity[0], encoding);
",
    ),
    // A column read from overflow pages, a row made, read or saved, a key
    // compared, one taken from a sort.
    (
        "  assert( pOp->p3>0 && pOp->p3<=(p->nMem+1 - p->nCursor) );
  REGISTER_TRACE(pOp->p3, pOut);
  break;
}

/* Opcode: Count ",
        "  assert( pOp->p3>0 && pOp->p3<=(p->nMem+1 - p->nCursor) );
  COUNT_SIZE(nByte);
  REGISTER_TRACE(pOp->p3, pOut);
  break;
}

/* Opcode: Count ",
    ),
    (
        "  if( !pOp->p3 ) Deephemeralize(pOut);
",
        "  if( !pOp->p3 ) Deephemeralize(pOut);
  COUNT_BYTES(pOut);
",
    ),
    (
        "  pC->deferredMoveto = 0;
  pC->cacheStatus = CACHE_STALE;
  colCacheCtr++;
",
        "  pC->deferredMoveto = 0;
  pC->cacheStatus = CACHE_STALE;
  COUNT_BYTES(pData);
  colCacheCtr++;
",
    ),
    (
        "      ((pOp->p5 & OPFLAG_USESEEKRESULT) ? pC->seekResult : 0)
      );
",
        "      ((pOp->p5 & OPFLAG_USESEEKRESULT) ? pC->seekResult : 0)
      );
  COUNT_BYTES(pIn2);
",
    ),
    (
        "    sqlite3VdbeMemReleaseMalloc(&m);
  }
  /* End of inlined",
        "    sqlite3VdbeMemReleaseMalloc(&m);
    COUNT_SIZE(nCellKey);
  }
  /* End of inlined",
    ),
    (
        "        if( rc==SQLITE_TOOBIG ) goto too_big;
        goto abort_due_to_error;
      }
    }
  }

op_column_out:
",
        "        if( rc==SQLITE_TOOBIG ) goto too_big;
        goto abort_due_to_error;
      }
      COUNT_BYTES(pDest);
    }
  }

op_column_out:
",
    ),
    (
        "  rc = sqlite3VdbeSorterCompare(pC, pIn3, nKeyCol, &res);
",
        "  rc = sqlite3VdbeSorterCompare(pC, pIn3, nKeyCol, &res);
  COUNT_BYTES(pIn3);
",
    ),
    (
        "  rc = sqlite3VdbeSorterRowkey(pC, pOut);
",
        "  rc = sqlite3VdbeSorterRowkey(pC, pOut);
  COUNT_BYTES(pOut);
",
    ),
    // An aggregate's step and result, and a virtual table's column.
    (
        "  (pCtx->pFunc->xSFunc)(pCtx,pCtx->argc,pCtx->argv); /* IMP: R-24505-23230 */

  if( pCtx->isError ){
",
        "  if( pCtx->argc>0 ) COUNT_BYTES(pCtx->argv[0]);
  (pCtx->pFunc->xSFunc)(pCtx,pCtx->argc,pCtx->argv); /* IMP: R-24505-23230 */

  if( pCtx->isError ){
",
    ),
    (
        "  sqlite3VdbeChangeEncoding(pMem, encoding);
  UPDATE_MAX_BLOBSIZE(pMem);
",
        "  sqlite3VdbeChangeEncoding(pMem, encoding);
  COUNT_BYTES(pMem);
  UPDATE_MAX_BLOBSIZE(pMem);
",
    ),
    (
        "  sqlite3VdbeChangeEncoding(pDest, encoding);
  REGISTER_TRACE(pOp->p3, pDest);
",
        "  sqlite3VdbeChangeEncoding(pDest, encoding);
  COUNT_BYTES(pDest);
  REGISTER_TRACE(pOp->p3, pDest);
",
    ),
    (
        "  if( db->xProgress ){
    u32 iPrior = p->aCounter[SQLITE_STMTSTATUS_VM_STEP];
    assert( 0 < db->nProgressOps );
    nProgressLimit = db->nProgressOps - (iPrior % db->nProgressOps);
  }else{
    nProgressLimit = LARGEST_UINT64;
  }
",
        "  if( db->xProgress ) nPeriod = db->nProgressOps;
  nSet = nLeft = nPeriod - (p->aCounter[SQLITE_STMTSTATUS_VM_STEP] % nPeriod);\n",
    ),
    (
        "    nVmStep++;\n",
        "    if( (--nLeft)==0 ){
      nVmStep += nSet;
      nSet = nLeft = nPeriod;
      if( sqlite3Stopped(db) ){
        rc = SQLITE_INTERRUPT;
        goto abort_due_to_error;
      }
    }\n",
    ),
    (
        "check_for_interrupt:
  if( AtomicLoad(&db->u1.isInterrupted) ) goto abort_due_to_interrupt;
#ifndef SQLITE_OMIT_PROGRESS_CALLBACK
  /* Call the progress callback if it is configured and the required number
  ** of VDBE ops have been executed (either since this invocation of
  ** sqlite3VdbeExec() or since last time the progress callback was called).
  ** If the progress callback returns non-zero, exit the virtual machine with
  ** a return code SQLITE_ABORT.
  */
  while( nVmStep>=nProgressLimit && db->xProgress!=0 ){
    assert( db->nProgressOps!=0 );
    nProgressLimit += db->nProgressOps;
    if( db->xProgress(db->pProgressArg) ){
      nProgressLimit = LARGEST_UINT64;
      rc = SQLITE_INTERRUPT;
      goto abort_due_to_error;
    }
  }
#endif

  break;
",
        "check_for_interrupt:\n  break;\n",
    ),
    (
        "  while( nVmStep>=nProgressLimit && db->xProgress!=0 ){
    nProgressLimit += db->nProgressOps;
    if( db->xProgress(db->pProgressArg) ){
      nProgressLimit = LARGEST_UINT64;
      rc = SQLITE_INTERRUPT;
      goto abort_due_to_error;
    }
  }
#endif
  p->aCounter[SQLITE_STMTSTATUS_VM_STEP] += (int)nVmStep;
",
        "#endif\n  p->aCounter[SQLITE_STMTSTATUS_VM_STEP] += (int)(nVmStep + nSet - nLeft);\n",
    ),
    // A sort: a look every 128 comparisons, or fewer of long records, each
    // KiB compared counting as one more.
    (
        "/*
** Free all memory belonging to the PmaReader object passed as the
** argument. All structure fields are set to zero before returning.
*/
",
        "static int vdbeSorterStopped(VdbeSorter *pSorter, int nByte){
  if( pSorter->bUseThreads ) return 0;
  pSorter->nCompare += 1+((u32)nByte>>10);
  if( pSorter->nCompare<128 ) return 0;
  pSorter->nCompare = 0;
  return sqlite3Stopped(pSorter->db);
}

/*
** Free all memory belonging to the PmaReader object passed as the
** argument. All structure fields are set to zero before returning.
*/
",
    ),
    // A row read back from a sort's file, and compared.
    (
        "    rc = vdbePmaReaderInit(pTask, &pTask->file, iOff, pReadr, &nDummy);
    iOff = pReadr->iEof;
",
        "    rc = vdbePmaReaderInit(pTask, &pTask->file, iOff, pReadr, &nDummy);
    iOff = pReadr->iEof;
    if( rc==SQLITE_OK && vdbeSorterStopped(pTask->pSorter, pReadr->nKey) ){
      rc = SQLITE_INTERRUPT;
    }
",
    ),
    (
        "    if( rc!=SQLITE_OK ) return rc;
  }

  for(i=pMerger->nTree-1; i>0; i--){
    vdbeMergeEngineCompare(pMerger, i);
",
        "    if( rc!=SQLITE_OK ) return rc;
    if( vdbeSorterStopped(pTask->pSorter, pMerger->aReadr[i].nKey) ){
      return SQLITE_INTERRUPT;
    }
  }

  for(i=pMerger->nTree-1; i>0; i--){
    vdbeMergeEngineCompare(pMerger, i);
    if( vdbeSorterStopped(pTask->pSorter,
                          pMerger->aReadr[pMerger->aTree[i]].nKey) ){
      return SQLITE_INTERRUPT;
    }
",
    ),
    (
        "  rc = vdbePmaReaderNext(&pMerger->aReadr[iPrev]);

  /* Update contents of aTree[] */
",
        "  rc = vdbePmaReaderNext(&pMerger->aReadr[iPrev]);
  if( rc==SQLITE_OK
   && vdbeSorterStopped(pTask->pSorter, pMerger->aReadr[iPrev].nKey)
  ){
    rc = SQLITE_INTERRUPT;
  }

  /* Update contents of aTree[] */
",
    ),
    // The sort of a list in memory. A merge that is stopped frees its
    // records, and the sort what is left in its slots; the records it had
    // not come to stay in the list, which is freed with the sorter.
    (
        "  u8 typeMask;
  SortSubtask aTask[FLEXARRAY];",
        "  u8 typeMask;
  u8 bStopped;
  u32 nCompare;
  SortSubtask aTask[FLEXARRAY];",
    ),
    (
        "    int res;
    res = pTask->xCompare(
",
        "    int res;
    VdbeSorter *pSorter = pTask->pSorter;
    if( vdbeSorterStopped(pSorter, MIN(p1->nVal, p2->nVal)) ){
      pSorter->bStopped = 1;
      *pp = p1;
      if( pSorter->list.aMemory==0 ){
        vdbeSorterRecordFree(0, pFinal);
        vdbeSorterRecordFree(0, p2);
      }
      return 0;
    }
    res = pTask->xCompare(
",
    ),
    (
        "      aSlot[i] = 0;
    }
    aSlot[i] = p;
",
        "      aSlot[i] = 0;
      if( pTask->pSorter->bStopped ){
        pList->pList = pNext;
        goto sort_stopped;
      }
    }
    aSlot[i] = p;
",
    ),
    (
        "    p = p ? vdbeSorterMerge(pTask, p, aSlot[i]) : aSlot[i];
",
        "    p = p ? vdbeSorterMerge(pTask, p, aSlot[i]) : aSlot[i];
    aSlot[i] = 0;
    if( pTask->pSorter->bStopped ){
      pList->pList = 0;
      goto sort_stopped;
    }
",
    ),
    (
        "  return pTask->pUnpacked->errCode;
}

/*
** Initialize a PMA-writer object.
",
        "  return pTask->pUnpacked->errCode;

sort_stopped:
  if( pList->aMemory==0 ){
    for(i=0; i<ArraySize(aSlot); i++) vdbeSorterRecordFree(0, aSlot[i]);
  }
  return SQLITE_INTERRUPT;
}

/*
** Initialize a PMA-writer object.
",
    ),
    (
        "  pSorter->mxKeysize = 0;
  sqlite3DbFree(db, pSorter->pUnpacked);
",
        "  pSorter->mxKeysize = 0;
  pSorter->bStopped = 0;
  sqlite3DbFree(db, pSorter->pUnpacked);
",
    ),
    // sqlite3BtreeCount: one turn a page.
    (
        "  while( rc==SQLITE_OK && !AtomicLoad(&db->u1.isInterrupted) ){
    int iIdx;                          /* Index of child node in parent */
",
        "  while( rc==SQLITE_OK ){
    int iIdx;                          /* Index of child node in parent */
    if( sqlite3Stopped(db) ) return SQLITE_INTERRUPT;
",
    ),
    // clearDatabasePage: a look every 64 pages given back.
    // A tree half cleared is never read again: the statement
    // writes, so the stop rolls its transaction back (`sqlite3VdbeHalt`), as
    // an I/O error here does; in one that only reads, the tree is a temporary
    // one of its own, closed with it.
    (
        "  int nPreformatSize;   /* Size of last cell written by TransferRow() */
};
",
        "  int nPreformatSize;   /* Size of last cell written by TransferRow() */
  u32 nCleared;         /* Pages since sqlite3Stopped() was last called */
};
",
    ),
    (
        "  hdr = pPage->hdrOffset;
  for(i=0; i<pPage->nCell; i++){
    pCell = findCell(pPage, i);
    if( !pPage->leaf ){
      rc = clearDatabasePage(",
        "  hdr = pPage->hdrOffset;
  pBt->nCleared++;
  for(i=0; i<pPage->nCell; i++){
    if( pBt->nCleared>=64 ){
      pBt->nCleared = 0;
      if( sqlite3Stopped(pBt->db) ){
        rc = SQLITE_INTERRUPT;
        goto cleardatabasepage_out;
      }
    }
    pCell = findCell(pPage, i);
    if( !pPage->leaf ){
      rc = clearDatabasePage(",
    ),
    // clearCellOverflow: the same for the pages of a long value, before the
    // first of them, also where a row is deleted or written over.
    (
        "    (CORRUPT_DB && (pInfo->nPayload + ovflPageSize)<ovflPageSize)
  );
",
        "    (CORRUPT_DB && (pInfo->nPayload + ovflPageSize)<ovflPageSize)
  );
  if( (pBt->nCleared += (u32)nOvfl)>=64 ){
    pBt->nCleared = 0;
    if( sqlite3Stopped(pBt->db) ) return SQLITE_INTERRUPT;
  }
",
    ),
    // sqlite3BtreeIndexMoveto: a key that is read whole from overflow pages
    // and compared, some twenty times in one search.
    (
        "        pCellKey = sqlite3Malloc( (u64)nCell+(u64)nOverrun );
",
        "        if( nCell>=65536 && sqlite3Stopped(pCur->pBtree->db) ){
          rc = SQLITE_INTERRUPT;
          goto moveto_index_finish;
        }
        pCellKey = sqlite3Malloc( (u64)nCell+(u64)nOverrun );
",
    ),
    // selectExpander: a select, a view's each time it is named.
    // Not while ALTER reads the schema again, whose errors are its own.
    (
        "  p->selFlags |= SF_Expanded;
  if( db->mallocFailed  ){
    return WRC_Abort;
  }
",
        "  p->selFlags |= SF_Expanded;
  if( db->mallocFailed  ){
    return WRC_Abort;
  }
  if( !IN_RENAME_OBJECT ){
    sqlite3ProgressCheck(pParse);
    if( pParse->rc==SQLITE_INTERRUPT ) return WRC_Abort;
  }
",
    ),
    // Calls with many arguments, each a turn over the first or over itself:
    // one look in eight or sixteen, and one for each that is large, or if the
    // first is. Few small arguments pay nothing.
    (
        "    if( (sqlite3MemCompare(argv[iBest], argv[i], pColl)^mask)>=0 ){
",
        "    if( ((i&15)==15 || IS_LARGE(argv[i]))
     && sqlite3Stopped(sqlite3_context_db_handle(context))
    ){
      sqlite3_result_error_code(context, SQLITE_INTERRUPT);
      return;
    }
    if( (sqlite3MemCompare(argv[iBest], argv[i], pColl)^mask)>=0 ){
",
    ),
    (
        "    nPath = sqlite3Strlen30(zPath);
    if( zPath[0]=='$' ){
      j = jsonLookupStep(p, 0, zPath+1, 0);
",
        "    nPath = sqlite3Strlen30(zPath);
    if( ((i&15)==15 || nPath>=65536 || p->nBlob>=65536)
     && sqlite3Stopped(p->db)
    ){
      sqlite3_result_error_code(ctx, SQLITE_INTERRUPT);
      goto json_extract_error;
    }
    if( zPath[0]=='$' ){
      j = jsonLookupStep(p, 0, zPath+1, 0);
",
    ),
    (
        "    if( zPath[0]!='$' ) goto jsonInsertIntoBlob_patherror;
",
        "    if( ((i&15)==15 || p->nBlob>=65536 || IS_LARGE(argv[i]))
     && sqlite3Stopped(p->db)
    ){
      sqlite3_result_error_code(ctx, SQLITE_INTERRUPT);
      jsonParseFree(p);
      return;
    }
    if( zPath[0]!='$' ) goto jsonInsertIntoBlob_patherror;
",
    ),
    (
        "    if( zPath[0]!='$' ){
      goto json_remove_patherror;
",
        "    if( ((i&15)==15 || p->nBlob>=65536 || IS_LARGE(argv[i]))
     && sqlite3Stopped(p->db)
    ){
      sqlite3_result_error_code(ctx, SQLITE_INTERRUPT);
      goto json_remove_done;
    }
    if( zPath[0]!='$' ){
      goto json_remove_patherror;
",
    ),
    // jsonMergePatch: a label of the patch, looked for among all the
    // target's. The function's error is the stop.
    (
        "  while( iPCursor<iPEnd ){  /* Algorithm line 07 */\n",
        "  while( iPCursor<iPEnd ){  /* Algorithm line 07 */
    if( sqlite3Stopped(pTarget->db) ) return JSON_MERGE_STOPPED;\n",
    ),
    (
        "#define JSON_MERGE_OK          0",
        "#define JSON_MERGE_STOPPED     9\n#define JSON_MERGE_OK          0",
    ),
    (
        "    }else if( rc==JSON_MERGE_TOODEEP ){\n",
        "    }else if( rc==JSON_MERGE_STOPPED ){
      sqlite3_result_error_code(ctx, SQLITE_INTERRUPT);
    }else if( rc==JSON_MERGE_TOODEEP ){\n",
    ),
    // JSON: one look for each 64 KiB gone through, of the input (`JsonParse`)
    // or of the text being made (`JsonString`). A smaller document pays one
    // comparison for each element, and no look.
    //
    // A stop takes the way of an error that is there already, out of memory
    // where a document is read or changed, a path's error in a lookup, one
    // already reported in the text; and is not mistaken for it, nor for
    // malformed JSON, where it is reported: `jsonResultOom`,
    // `jsonBadPathError`, `jsonReturnString`.
    // The mark of a stop is never put on a document that is in the cache.
    (
        "  u8 *aIns;          /* Content to be inserted */
};
",
        "  u8 *aIns;          /* Content to be inserted */
  u32 iLook;         /* Where sqlite3Stopped() was last called */
};
",
    ),
    (
        "  char zSpace[100];        /* Initial static space */
};
",
        "  char zSpace[100];        /* Initial static space */
  u64 nLook;               /* nUsed as sqlite3Stopped() was last called */
};
",
    ),
    (
        "static u32 jsonUnescapeOneChar(const char*, u32, u32*);
",
        "static u32 jsonUnescapeOneChar(const char*, u32, u32*);

#define JSON_STOPPED           2           /* JsonParse.oom: told to stop */
#define JSTRING_STOPPED        0x10        /* JsonString.eErr: the same */
#define JSTRING_TOOBIG         0x20        /* JsonString.eErr: no more of it */
#define JSON_LOOKUP_STOPPED    0xfffffffa  /* jsonLookupStep() was */
#define JSON_COUNT_STOPPED     0xffffffff  /* jsonbArrayCount() was */

static SQLITE_NOINLINE int jsonLook(JsonParse *p, u32 i){
  p->iLook = i;
  return sqlite3Stopped(p->db);
}
/* Whether to stop, at i of p, from where it only goes up. Back at a smaller
** one, the difference is large, and costs a look. */
#define JSON_STOPS(p,i) \\
  ( RARELY((u32)((i)-(p)->iLook)>=65536) && jsonLook(p,i) )

static void jsonResultOom(sqlite3_context *ctx, const JsonParse *p){
  if( p->oom==JSON_STOPPED ){
    sqlite3_result_error_code(ctx, SQLITE_INTERRUPT);
  }else{
    sqlite3_result_error_nomem(ctx);
  }
}
",
    ),
    (
        "  p->nUsed = 0;
  p->bStatic = 1;
}
",
        "  p->nUsed = 0;
  p->nLook = 0;
  p->bStatic = 1;
}
",
    ),
    (
        "/* Report JSON nested too deep
*/
",
        "/* Whether to stop, and if so reports it. The text is then empty and
** takes no more, as after the errors around this. So it is where the text is
** more than eight times the longest value: no JSONB is that much shorter, and
** its memory, up to 2 GiB, could not be freed in time.
*/
static SQLITE_NOINLINE int jsonStringLook(JsonString *p){
  sqlite3 *db = sqlite3_context_db_handle(p->pCtx);
  p->nLook = p->nUsed;
  if( sqlite3Stopped(db) ){
    p->eErr |= JSTRING_STOPPED;
    sqlite3_result_error_code(p->pCtx, SQLITE_INTERRUPT);
  }else if( p->nUsed>>3 > (u64)db->aLimit[SQLITE_LIMIT_LENGTH] ){
    p->eErr |= JSTRING_TOOBIG;
    sqlite3_result_error_toobig(p->pCtx);
  }else{
    return 0;
  }
  jsonStringReset(p);
  return 1;
}
#define JSTRING_STOPS(p) \\
  ( RARELY((p)->nUsed-(p)->nLook>=65536) && jsonStringLook(p) )

/* Report JSON nested too deep
*/
",
    ),
    (
        "  }else if( p->eErr & JSTRING_TOODEEP ){
",
        "  }else if( p->eErr & JSTRING_STOPPED ){
    sqlite3_result_error_code(p->pCtx, SQLITE_INTERRUPT);
  }else if( p->eErr & JSTRING_TOOBIG ){
    sqlite3_result_error_toobig(p->pCtx);
  }else if( p->eErr & JSTRING_TOODEEP ){
",
    ),
    // jsonAppendString, which makes six bytes of one; jsonAppendSqlValue, for
    // each value of json_array, json_object and the aggregates.
    (
        "    z++;
    N--;
  }
  p->zBuf[p->nUsed++] = '\"';
",
        "    z++;
    N--;
    if( JSTRING_STOPS(p) ) return;
  }
  p->zBuf[p->nUsed++] = '\"';
",
    ),
    (
        "  sqlite3_value *pValue          /* Value to append */
){
",
        "  sqlite3_value *pValue          /* Value to append */
){
  if( (p->eErr & (JSTRING_STOPPED|JSTRING_TOOBIG))!=0 ) return;
  if( JSTRING_STOPS(p) ) return;
",
    ),
    // jsonObjectFunc: no error of a later label in place of a stop.
    (
        "  for(i=0; i<argc; i+=2){
    if( sqlite3_value_type(argv[i])!=SQLITE_TEXT ){
      sqlite3_result_error(ctx, \"json_object() labels must be TEXT\", -1);
",
        "  for(i=0; i<argc; i+=2){
    if( jx.eErr & (JSTRING_STOPPED|JSTRING_TOOBIG) ) break;
    if( sqlite3_value_type(argv[i])!=SQLITE_TEXT ){
      sqlite3_result_error(ctx, \"json_object() labels must be TEXT\", -1);
",
    ),
    // jsonTranslateTextToBlob, an object and an array, and its callers.
    (
        "    for(j=i+1;;j++){
      u32 iBlob = pParse->nBlob;
",
        "    for(j=i+1;;j++){
      u32 iBlob = pParse->nBlob;
      if( JSON_STOPS(pParse, j) ){
        pParse->oom = JSON_STOPPED;
        return -1;
      }
",
    ),
    (
        "    for(j=i+1;;j++){
      x = jsonTranslateTextToBlob(pParse, j);
",
        "    for(j=i+1;;j++){
      if( JSON_STOPS(pParse, j) ){
        pParse->oom = JSON_STOPPED;
        return -1;
      }
      x = jsonTranslateTextToBlob(pParse, j);
",
    ),
    (
        "  i = jsonTranslateTextToBlob(pParse, 0);
  if( pParse->oom ) i = -1;
",
        "  i = jsonTranslateTextToBlob(pParse, 0);
  if( i>0 && JSON_STOPS(pParse, (u32)i) ) pParse->oom = JSON_STOPPED;
  if( pParse->oom ) i = -1;
",
    ),
    (
        "      if( pParse->oom ){
        sqlite3_result_error_nomem(pCtx);
",
        "      if( pParse->oom ){
        jsonResultOom(pCtx, pParse);
",
    ),
    (
        "  if( px.oom ){
    sqlite3DbFree(px.db, px.aBlob);
    sqlite3_result_error_nomem(pStr->pCtx);
",
        "  if( px.oom ){
    sqlite3DbFree(px.db, px.aBlob);
    jsonResultOom(pStr->pCtx, &px);
",
    ),
    (
        "        if( jsonConvertTextToBlob(pParse, ctx) ){
          sqlite3_result_error(ctx, \"malformed JSON\", -1);
",
        "        if( jsonConvertTextToBlob(pParse, ctx) ){
          if( pParse->oom!=JSON_STOPPED ){
            sqlite3_result_error(ctx, \"malformed JSON\", -1);
          }
",
    ),
    (
        "  if( p->oom ){
    sqlite3_result_error_nomem(ctx);
    return;
  }
  flgs = ",
        "  if( p->oom ){
    jsonResultOom(ctx, p);
    return;
  }
  flgs = ",
    ),
    (
        "        if( p->oom ){
          sqlite3_result_error_nomem(ctx);
        }else if( p->nErr ){
",
        "        if( p->oom==JSON_STOPPED ){
          jsonResultOom(ctx, p);
          jsonParseFree(p);
          return;
        }else if( p->oom ){
          sqlite3_result_error_nomem(ctx);
        }else if( p->nErr ){
",
    ),
    (
        "  if( iErrPos<0 ){
    sqlite3_result_error_nomem(ctx);
",
        "  if( iErrPos<0 ){
    jsonResultOom(ctx, &s);
",
    ),
    (
        "      if( p->sParse.oom ){
        return SQLITE_NOMEM;
      }
",
        "      if( p->sParse.oom ){
        return p->sParse.oom==JSON_STOPPED ? SQLITE_INTERRUPT : SQLITE_NOMEM;
      }
",
    ),
    // jsonbValidityCheck, an array and an object, and its two callers that
    // are given a large one. It marks the parse, which is the caller's own.
    (
        "static u32 jsonbValidityCheck(
  const JsonParse *pParse, ",
        "static u32 jsonbValidityCheck(
  JsonParse *pParse, ",
    ),
    (
        "    case JSONB_ARRAY: {
      u32 sub;
      j = i+n;
      k = j+sz;
      while( j<k ){
",
        "    case JSONB_ARRAY: {
      u32 sub;
      j = i+n;
      k = j+sz;
      while( j<k ){
        if( JSON_STOPS(pParse, j) ){
          pParse->oom = JSON_STOPPED;
          return j+1;
        }
",
    ),
    (
        "      u32 cnt = 0;
      u32 sub;
      j = i+n;
      k = j+sz;
      while( j<k ){
",
        "      u32 cnt = 0;
      u32 sub;
      j = i+n;
      k = j+sz;
      while( j<k ){
        if( JSON_STOPS(pParse, j) ){
          pParse->oom = JSON_STOPPED;
          return j+1;
        }
",
    ),
    (
        "      memset(&py, 0, sizeof(py));
",
        "      memset(&py, 0, sizeof(py));
      py.db = sqlite3_context_db_handle(ctx);
",
    ),
    (
        "          res = 0==jsonbValidityCheck(&py, 0, py.nBlob, 1);
",
        "          res = 0==jsonbValidityCheck(&py, 0, py.nBlob, 1);
          if( py.oom ){
            jsonResultOom(ctx, &py);
            return;
          }
",
    ),
    (
        "    iErrPos = (i64)jsonbValidityCheck(&s, 0, s.nBlob, 1);
",
        "    iErrPos = (i64)jsonbValidityCheck(&s, 0, s.nBlob, 1);
    if( s.oom ) iErrPos = -1;
",
    ),
    // jsonTranslateBlobToText: an escape, an array's element, an object's
    // label or value. jsonPrettyIndent comes before each element too.
    (
        "      while( sz2>0 ){
",
        "      while( sz2>0 ){
        if( JSTRING_STOPS(pOut) ) break;
",
    ),
    (
        "        j = jsonTranslateBlobToText(pParse, j, pOut);
        jsonAppendChar(pOut, ',');
",
        "        j = jsonTranslateBlobToText(pParse, j, pOut);
        jsonAppendChar(pOut, ',');
        if( JSTRING_STOPS(pOut) ) break;
",
    ),
    (
        "        jsonAppendChar(pOut, (x++ & 1) ? ',' : ':');
",
        "        jsonAppendChar(pOut, (x++ & 1) ? ',' : ':');
        if( JSTRING_STOPS(pOut) ) break;
",
    ),
    (
        "  for(jj=0; jj<pPretty->nIndent; jj++){
",
        "  for(jj=0; jj<pPretty->nIndent; jj++){
    if( JSTRING_STOPS(pPretty->pOut) ) return;
",
    ),
    // jsonExtractFunc: no error of a later path in place of a stop.
    (
        "        jsonAppendSeparator(&jx);
        jsonTranslateBlobToText(p, j, &jx);
",
        "        jsonAppendSeparator(&jx);
        jsonTranslateBlobToText(p, j, &jx);
        if( jx.eErr & (JSTRING_STOPPED|JSTRING_TOOBIG) ) goto json_extract_error;
",
    ),
    // jsonbArrayCount, and who asks it.
    (
        "  for(i=iRoot+n; n>0 && i<iEnd; i+=sz+n, k++){
",
        "  for(i=iRoot+n; n>0 && i<iEnd; i+=sz+n, k++){
    if( JSON_STOPS(pParse, i) ) return JSON_COUNT_STOPPED;
",
    ),
    (
        "        kk = jsonbArrayCount(pParse, iRoot);
",
        "        kk = jsonbArrayCount(pParse, iRoot);
        if( kk==JSON_COUNT_STOPPED ) return JSON_LOOKUP_STOPPED;
",
    ),
    (
        "    cnt = jsonbArrayCount(p, i);
  }
",
        "    cnt = jsonbArrayCount(p, i);
    if( cnt==JSON_COUNT_STOPPED ){
      sqlite3_result_error_code(ctx, SQLITE_INTERRUPT);
      eErr = 1;
    }
  }
",
    ),
    // jsonLookupStep: a label, an element. Nothing is changed yet.
    (
        "#define JSON_LOOKUP_ISERROR(x) ((x)>=JSON_LOOKUP_PATHERROR)",
        "#define JSON_LOOKUP_ISERROR(x) ((x)>=JSON_LOOKUP_STOPPED)",
    ),
    (
        "    while( j<iEnd ){
      int rawLabel;
      const char *zLabel;
",
        "    while( j<iEnd ){
      int rawLabel;
      const char *zLabel;
      if( JSON_STOPS(pParse, j) ) return JSON_LOOKUP_STOPPED;
",
    ),
    (
        "    while( j<iEnd ){
      if( kk==0 ){
",
        "    while( j<iEnd ){
      if( JSON_STOPS(pParse, j) ) return JSON_LOOKUP_STOPPED;
      if( kk==0 ){
",
    ),
    (
        "  char *zMsg;
  if( rc==(int)JSON_LOOKUP_NOTARRAY ){
",
        "  char *zMsg;
  if( rc==(int)JSON_LOOKUP_STOPPED ){
    if( ctx ) sqlite3_result_error_code(ctx, SQLITE_INTERRUPT);
    return 0;
  }
  if( rc==(int)JSON_LOOKUP_NOTARRAY ){
",
    ),
    (
        "          p->iEnd = 0;
          return SQLITE_OK;
        }
",
        "          p->iEnd = 0;
          return SQLITE_OK;
        }
        if( i==JSON_LOOKUP_STOPPED ){
          jsonEachCursorReset(p);
          return SQLITE_INTERRUPT;
        }
",
    ),
    // jsonAfterEditSizeAdjust: each level above a change, up to 1000, can
    // move all that follows it. Marked so, the document changes no more.
    (
        "  assert( pParse->delta!=0 );
  assert( pParse->nBlobAlloc >= pParse->nBlob );
",
        "  assert( pParse->delta!=0 );
  assert( pParse->nBlobAlloc >= pParse->nBlob );
  if( pParse->nBlob-iRoot>=65536 && pParse->oom==0
   && sqlite3Stopped(pParse->db)
  ){
    pParse->oom = JSON_STOPPED;
  }
",
    ),
    (
        "    }else if( rc==JSON_MERGE_OOM ){
      sqlite3_result_error_nomem(ctx);
",
        "    }else if( rc==JSON_MERGE_OOM ){
      jsonResultOom(ctx, pTarget);
",
    ),
    (
        "      int isEqual;   /* true if the patch and target labels match */
",
        "      int isEqual;   /* true if the patch and target labels match */
      if( JSON_STOPS(pTarget, iTCursor) ) return JSON_MERGE_STOPPED;
",
    ),
    // jsonEachPathLength: a lookup for each `.` and `[` of the root's path,
    // in the first row of json_tree, each of which reads the path again.
    (
        "        z[n] = cSaved;
        if( JSON_LOOKUP_ISERROR(x) ) continue;
",
        "        z[n] = cSaved;
        if( x==JSON_LOOKUP_STOPPED || sqlite3Stopped(p->db) ) return -1;
        if( JSON_LOOKUP_ISERROR(x) ) continue;
",
    ),
    (
        "        j = jsonEachPathLength(p);
",
        "        j = jsonEachPathLength(p);
        if( j==(u32)-1 ){
          sqlite3_result_error_code(ctx, SQLITE_INTERRUPT);
          break;
        }
",
    ),
    (
        "      u32 n = jsonEachPathLength(p);
",
        "      u32 n = jsonEachPathLength(p);
      if( n==(u32)-1 ){
        sqlite3_result_error_code(ctx, SQLITE_INTERRUPT);
        break;
      }
",
    ),
    // printf and strftime: a conversion of the format, one look in 1024.
    (
        "  for(; (c=(*fmt))!=0; ++fmt){
    if( c!='%' ){
",
        "  for(u32 nLook=1; (c=(*fmt))!=0; ++fmt, ++nLook){
    if( bArgList
     && ((nLook&1023)==0 || (pArgList->nUsed<pArgList->nArg
                          && IS_LARGE(pArgList->apArg[pArgList->nUsed])))
     && sqlite3Stopped(pAccum->db)
    ){
      sqlite3_str_reset(pAccum);
      pAccum->accError = SQLITE_INTERRUPT;
      return;
    }
    if( c!='%' ){
",
    ),
    (
        "  }else if( pStr->accError==SQLITE_NOMEM ){
    sqlite3_result_error_nomem(pCtx);
",
        "  }else if( pStr->accError==SQLITE_INTERRUPT ){
    sqlite3_result_error_code(pCtx, SQLITE_INTERRUPT);
  }else if( pStr->accError==SQLITE_NOMEM ){
    sqlite3_result_error_nomem(pCtx);
",
    ),
    (
        "  for(i=j=0; zFmt[i]; i++){
    char cf;
    if( zFmt[i]!='%' ) continue;
",
        "  for(i=j=0; zFmt[i]; i++){
    char cf;
    if( zFmt[i]!='%' ) continue;
    if( (++nLook&1023)==0 && sqlite3Stopped(db) ){
      sqlite3_str_free(pRes);
      sqlite3_result_error_code(context, SQLITE_INTERRUPT);
      return;
    }
",
    ),
    (
        "  const char *zFmt;
  sqlite3_str *pRes;
",
        "  const char *zFmt;
  sqlite3_str *pRes;
  u32 nLook = 0;
",
    ),
    // concat and concat_ws: an argument copied, one look if it is large. A
    // result that is too large is refused, as it would be, before it is made.
    (
        "  n += (argc-1)*(i64)nSep;
",
        "  if( n>sqlite3_context_db_handle(context)->aLimit[SQLITE_LIMIT_LENGTH] ){
    sqlite3_result_error_toobig(context);
    return;
  }
  n += (argc-1)*(i64)nSep;
",
    ),
    (
        "      int k = sqlite3_value_bytes(argv[i]);
      const char *v = (const char*)sqlite3_value_text(argv[i]);
",
        "      int k = sqlite3_value_bytes(argv[i]);
      const char *v = (const char*)sqlite3_value_text(argv[i]);
      if( k>=65536 && sqlite3Stopped(sqlite3_context_db_handle(context)) ){
        sqlite3_free(z);
        sqlite3_result_error_code(context, SQLITE_INTERRUPT);
        return;
      }
",
    ),
    // The words of a text as fts5 reads them.
    (
        "static int sqlite3Fts5Tokenize(
  Fts5Config *pConfig,            /* FTS5 Configuration object */
  int flags,                      /* FTS5_TOKENIZE_* flags */
  const char *pText, int nText,   /* Text to tokenize */
  void *pCtx,                     /* Context passed to xToken() */
  int (*xToken)(void*, int, const char*, int, int, int)    /* Callback */
){
  int rc = SQLITE_OK;
",
        "typedef struct Fts5Look Fts5Look;
struct Fts5Look {
  sqlite3 *db;
  int iLook;                      /* Where sqlite3Stopped() was last called */
  void *pCtx;                     /* The caller's context and callback */
  int (*xToken)(void*, int, const char*, int, int, int);
};
static int fts5LookToken(
  void *pCtx, int tflags, const char *pToken, int nToken, int iStart, int iEnd
){
  Fts5Look *p = (Fts5Look*)pCtx;
  if( iEnd-p->iLook>=4096 ){
    p->iLook = iEnd;
    if( sqlite3Stopped(p->db) ) return SQLITE_INTERRUPT;
  }
  return p->xToken(p->pCtx, tflags, pToken, nToken, iStart, iEnd);
}

static int sqlite3Fts5Tokenize(
  Fts5Config *pConfig,            /* FTS5 Configuration object */
  int flags,                      /* FTS5_TOKENIZE_* flags */
  const char *pText, int nText,   /* Text to tokenize */
  void *pCtx,                     /* Context passed to xToken() */
  int (*xToken)(void*, int, const char*, int, int, int)    /* Callback */
){
  int rc = SQLITE_OK;
  Fts5Look look;
  if( nText>=65536 ){
    look.db = pConfig->db;
    look.iLook = 0;
    look.pCtx = pCtx;
    look.xToken = xToken;
    pCtx = (void*)&look;
    xToken = fts5LookToken;
  }
",
    ),
    // The sort of those words, before any is saved. A table of fts5 whose
    // words could not be saved refuses to commit until it is rolled back.
    (
        "  Fts5HashEntry *pScan;           /* Current ordered scan item */
",
        "  Fts5HashEntry *pScan;           /* Current ordered scan item */
  sqlite3 *db;
  u32 nLook;                      /* Steps of a sort */
  int bStopped;                   /* Told to stop in one */
",
    ),
    (
        "    pNew->eDetail = pConfig->eDetail;

    pNew->nSlot = 1024;
",
        "    pNew->eDetail = pConfig->eDetail;
    pNew->db = pConfig->db;

    pNew->nSlot = 1024;
",
    ),
    (
        "static Fts5HashEntry *fts5HashEntryMerge(
",
        "static Fts5HashEntry *fts5HashEntryMerge(
  Fts5Hash *pHash,
",
    ),
    (
        "  while( p1 || p2 ){
    if( p1==0 ){
      *ppOut = p2;
",
        "  while( p1 || p2 ){
    if( ((++pHash->nLook)&1023)==0 && sqlite3Stopped(pHash->db) ){
      pHash->bStopped = 1;
      return 0;
    }
    if( p1==0 ){
      *ppOut = p2;
",
    ),
    (
        "  *ppSorted = 0;
  ap = sqlite3_malloc64(sizeof(Fts5HashEntry*) * nMergeSlot);
",
        "  *ppSorted = 0;
  pHash->bStopped = 0;
  ap = sqlite3_malloc64(sizeof(Fts5HashEntry*) * nMergeSlot);
",
    ),
    (
        "          pEntry = fts5HashEntryMerge(pEntry, ap[i]);
",
        "          pEntry = fts5HashEntryMerge(pHash, pEntry, ap[i]);
          if( pHash->bStopped ) goto sort_stopped;
",
    ),
    (
        "    pList = fts5HashEntryMerge(pList, ap[i]);
  }

  sqlite3_free(ap);
  *ppSorted = pList;
  return SQLITE_OK;
",
        "    pList = fts5HashEntryMerge(pHash, pList, ap[i]);
    if( pHash->bStopped ) goto sort_stopped;
  }

  sqlite3_free(ap);
  *ppSorted = pList;
  return SQLITE_OK;

sort_stopped:
  sqlite3_free(ap);
  return SQLITE_INTERRUPT;
",
    ),
    (
        "/*
** This function is used to allocate an Fts3SegReader that iterates through
** a subset of the terms stored in the Fts3Table.pendingTerms array.
",
        "/*
** Sorts as qsort() with the above, which cannot be told to stop, by pieces
** of 4096 that are then merged. No two terms are equal.
*/
static int fts3SortElems(sqlite3 *db, Fts3HashElem **a, int n){
  Fts3HashElem **aTmp;
  i64 i, w;
  for(i=0; i<n; i+=4096){
    if( i && sqlite3Stopped(db) ) return SQLITE_INTERRUPT;
    qsort(&a[i], (size_t)MIN(4096,n-i), sizeof(a[0]), fts3CompareElemByTerm);
  }
  if( n<=4096 ) return SQLITE_OK;
  aTmp = (Fts3HashElem**)sqlite3_malloc64((u64)n*sizeof(a[0]));
  if( aTmp==0 ) return SQLITE_NOMEM;
  for(w=4096; w<n; w*=2){
    for(i=0; i<n; i+=2*w){
      i64 i1 = i, n1 = MIN(i+w,n), i2 = n1, n2 = MIN(i+2*w,n), k;
      for(k=i; k<n2; k++){
        if( (k&1023)==0 && sqlite3Stopped(db) ){
          sqlite3_free(aTmp);
          return SQLITE_INTERRUPT;
        }
        if( i2>=n2 || (i1<n1 && fts3CompareElemByTerm(&a[i1], &a[i2])<0) ){
          aTmp[k] = a[i1++];
        }else{
          aTmp[k] = a[i2++];
        }
      }
    }
    memcpy(a, aTmp, (size_t)n*sizeof(a[0]));
  }
  sqlite3_free(aTmp);
  return SQLITE_OK;
}

/*
** This function is used to allocate an Fts3SegReader that iterates through
** a subset of the terms stored in the Fts3Table.pendingTerms array.
",
    ),
    (
        "      qsort(aElem, nElem, sizeof(Fts3HashElem *), fts3CompareElemByTerm);
",
        "      rc = fts3SortElems(p->db, aElem, nElem);
      if( rc!=SQLITE_OK ) nElem = 0;
",
    ),
    (
        "      int nKey = fts3HashKeysize(pE);
      if( nTerm==0 || (nKey>=nTerm",
        "      int nKey = fts3HashKeysize(pE);
      if( ((++nLook)&1023)==0 && sqlite3Stopped(p->db) ){
        rc = SQLITE_INTERRUPT;
        nElem = 0;
        break;
      }
      if( nTerm==0 || (nKey>=nTerm",
    ),
    (
        "    int nAlloc = 0;               /* Size of allocated array at aElem */
",
        "    int nAlloc = 0;               /* Size of allocated array at aElem */
    u32 nLook = 0;
",
    ),
    // Their hash table made twice as large, as it can hold millions. A stop
    // leaves it whole to be freed, not to be searched: it is raised in a
    // statement that writes, whose rollback empties the table.
    (
        "  for(i=0; i<pHash->nSlot; i++){
    while( apOld[i] ){
      unsigned int iHash;
",
        "  pHash->bStopped = 0;
  for(i=0; i<pHash->nSlot; i++){
    if( (i&1023)==1023 && pHash->bStopped==0 && sqlite3Stopped(pHash->db) ){
      pHash->bStopped = 1;
    }
    if( pHash->bStopped ){
      apNew[i] = apOld[i];   /* All that comes here is of this slot */
      continue;
    }
    while( apOld[i] ){
      unsigned int iHash;
",
    ),
    (
        "  pHash->nSlot = nNew;
  pHash->aSlot = apNew;
  return SQLITE_OK;
",
        "  pHash->nSlot = nNew;
  pHash->aSlot = apNew;
  return pHash->bStopped ? SQLITE_INTERRUPT : SQLITE_OK;
",
    ),
    (
        "    Fts3HashElem *chain;     /* Pointer to first entry with this hash */
  } *ht;
};
",
        "    Fts3HashElem *chain;     /* Pointer to first entry with this hash */
  } *ht;
  sqlite3 *db;            /* Whom to ask whether to stop, or 0 */
  int bStopped;           /* Told to */
};
",
    ),
    (
        "  pNew->htsize = 0;
  pNew->ht = 0;
}

/* Remove all entries from a hash table.  Reclaim all memory.
** Call this routine to delete a hash table or to reset a hash table
** to the empty state.
*/
SQLITE_PRIVATE void sqlite3Fts3HashClear(Fts3Hash *pH){
  Fts3HashElem *elem;         /* For looping over all elements of the table */
",
        "  pNew->htsize = 0;
  pNew->ht = 0;
  pNew->db = 0;
  pNew->bStopped = 0;
}

/* Remove all entries from a hash table.  Reclaim all memory.
** Call this routine to delete a hash table or to reset a hash table
** to the empty state.
*/
SQLITE_PRIVATE void sqlite3Fts3HashClear(Fts3Hash *pH){
  Fts3HashElem *elem;         /* For looping over all elements of the table */
  pH->bStopped = 0;
",
    ),
    (
        "  for(elem=pH->first, pH->first=0; elem; elem = next_elem){
    int h = (*xHash)(elem->pKey, elem->nKey) & (new_size-1);
",
        "  Fts3HashElem *pLast = pH->first; /* It stays the last in the list */
  u32 nLook = 0;
  for(elem=pH->first, pH->first=0; elem; elem = next_elem){
    if( ((++nLook)&1023)==0 && pH->db && sqlite3Stopped(pH->db) ){
      pLast->next = elem;
      elem->prev = pLast;
      pH->bStopped = 1;
      return 0;
    }
    int h = (*xHash)(elem->pKey, elem->nKey) & (new_size-1);
",
    ),
    (
        "      sqlite3_free(pList);
      rc = SQLITE_NOMEM;
    }
  }
  if( rc==SQLITE_OK ){
    assert( (i64)p->nPendingData + pList->nData + nToken
",
        "      sqlite3_free(pList);
      rc = SQLITE_NOMEM;
    }
    if( pHash->bStopped ) rc = SQLITE_INTERRUPT;
  }
  if( rc==SQLITE_OK ){
    assert( (i64)p->nPendingData + pList->nData + nToken
",
    ),
    (
        "    fts3HashInit(&p->aIndex[i].hPending, FTS3_HASH_STRING, 1);
",
        "    fts3HashInit(&p->aIndex[i].hPending, FTS3_HASH_STRING, 1);
    p->aIndex[i].hPending.db = db;
",
    ),
    // The words of a text as fts4 reads them.
    (
        "    int i;
    if( iPos>=nWord ) nWord = iPos+1;
",
        "    int i;
    if( (++nLook&1023)==0 && sqlite3Stopped(p->db) ){
      rc = SQLITE_INTERRUPT;
      break;
    }
    if( iPos>=nWord ) nWord = iPos+1;
",
    ),
    (
        "  char const *zToken;
  int nToken = 0;

  sqlite3_tokenizer *pTokenizer = p->pTokenizer;
",
        "  char const *zToken;
  int nToken = 0;
  u32 nLook = 0;

  sqlite3_tokenizer *pTokenizer = p->pTokenizer;
",
    ),
    // fts5ApiInst: a match, as `highlight` and `snippet` ask for each, in
    // one call whose time grows with the square of their number. Not the
    // first: `rank` asks for that one in every row.
    (
        "    if( iIdx<0 || iIdx>=pCsr->nInstCount ){
      rc = SQLITE_RANGE;
    }else{
      *piPhrase = ",
        "    if( (iIdx&63)==63
     && sqlite3Stopped(((Fts5Table*)pCsr->base.pVtab)->pConfig->db)
    ){
      *piPhrase = *piCol = *piOff = 0;
      rc = SQLITE_INTERRUPT;
    }else if( iIdx<0 || iIdx>=pCsr->nInstCount ){
      rc = SQLITE_RANGE;
    }else{
      *piPhrase = ",
    ),
];

/// Whether SQLite is built as published.
fn unchanged() -> bool {
    println!("cargo:rerun-if-env-changed=WASMKEEP_UPSTREAM_SQLITE");
    std::env::var_os("WASMKEEP_UPSTREAM_SQLITE").is_some_and(|v| v == "1")
}

/// Upstream's source with [`STOPS`], written to `out`.
fn patched(upstream: &str, out: &std::path::Path) -> std::path::PathBuf {
    println!("cargo:rerun-if-changed=stops.rs");
    let mut source = std::fs::read_to_string(upstream).expect("sqlite3.c");
    assert!(
        source.contains(&format!("\"{SOURCE_ID}\"")),
        "stops.rs was read against SQLite {SOURCE_ID}: see SOURCE_ID there"
    );
    for (find, put) in STOPS {
        assert_eq!(
            source.matches(find).count(),
            1,
            "stops.rs does not fit this SQLite: {find}"
        );
        source = source.replacen(find, put, 1);
    }
    let define = format!("#define SQLITE_SOURCE_ID      \"{SOURCE_ID}\"");
    assert_eq!(source.matches(&define).count(), 1, "one source id");
    let marked = format!("{}{MARK}\"", &define[..define.len() - MARK.len() - 1]);
    source = source.replacen(&define, &marked, 1);
    let path = out.join("sqlite3.c");
    std::fs::write(&path, source).expect("the patched sqlite3.c");
    path
}
