// The changes made to `sqlite3/sqlite3.c`, which is upstream's byte for byte:
// each is a text of it, found exactly once, and what takes its place. A text
// that is not there (a new SQLite) fails the build.
// `WASMKEEP_UPSTREAM_SQLITE=1` builds without them.
//
// Upstream asks the progress handler, and looks at the interrupt flag, only
// where a loop turns and where a row is returned. Here before an opcode,
// every `nProgressOps` of them whichever they are; in the sort of a list in
// memory (the only one with `temp_store = MEMORY`); for each page of a
// `count(*)`; where a view's text is copied into a query being prepared (as
// one is folded into the query, the host's authorizer is asked, and looks); in
// the calls whose time grows with the square of their input (`json_patch`,
// fts5's `highlight` and `snippet`); and in those that go through a large
// value once for each argument (`max`, `json_extract` and its like).

/// The SQLite that the changes were read against. Another one fails the
/// build: a text can still be there, and the code around it be another.
/// Read each place again, run SQLite's own tests on the result, then put
/// the new one here.
const SOURCE_ID: &str =
    "2026-10-16 14:45:20 555e07ef33f69a0957d24d8e555b702464a131d6f1607f4c3c1e4551e8e6ca76";

/// What the last four digits of the source id become, as SQLite asks of an
/// edited copy. The host checks it as it starts (`wasmkeep_storage::check_sqlite`):
/// a build with another SQLite is not to go unnoticed.
const MARK: &str = "alt1";

const STOPS: &[(&str, &str)] = &[
    // Whether the running statement must stop.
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
#define COUNT_BYTES(P) \\
  if( ((P)->flags & (MEM_Str|MEM_Blob))!=0 && (P)->n>=65536 ){ \\
    u32 nStep = (u32)(P)->n>>16; \\
    nLeft = nLeft>nStep ? nLeft-nStep : 1; \\
  }
",
    ),
    (
        "  REGISTER_TRACE(pOp->p3, pOut);
  UPDATE_MAX_BLOBSIZE(pOut);
  break;
}

/* Opcode: ClrSubtype",
        "  if( pCtx->argc>0 ) COUNT_BYTES(pCtx->argv[0]);
  COUNT_BYTES(pOut);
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
        "    res = sqlite3MemCompare(pIn3, pIn1, pOp->p4.pColl);
",
        "    res = sqlite3MemCompare(pIn3, pIn1, pOp->p4.pColl);
    COUNT_BYTES(pIn1);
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
    if( pSorter->bUseThreads==0 && (++pSorter->nCompare & 127)==0
     && sqlite3Stopped(pSorter->db)
    ){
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
    // one look in eight or sixteen. Few arguments pay nothing.
    (
        "    if( (sqlite3MemCompare(argv[iBest], argv[i], pColl)^mask)>=0 ){
",
        "    if( (i&15)==15 && sqlite3Stopped(sqlite3_context_db_handle(context)) ){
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
        "    if( (i&15)==15 && sqlite3Stopped(p->db) ){
      sqlite3_result_error_code(ctx, SQLITE_INTERRUPT);
      goto json_extract_error;
    }
    nPath = sqlite3Strlen30(zPath);
    if( zPath[0]=='$' ){
      j = jsonLookupStep(p, 0, zPath+1, 0);
",
    ),
    (
        "  for(i=1; i<argc-1; i+=2){
    if( sqlite3_value_type(argv[i])==SQLITE_NULL ) continue;
    zPath = (const char*)sqlite3_value_text(argv[i]);
    if( zPath==0 ){
      sqlite3_result_error_nomem(ctx);
",
        "  for(i=1; i<argc-1; i+=2){
    if( (i&15)==15 && sqlite3Stopped(p->db) ){
      sqlite3_result_error_code(ctx, SQLITE_INTERRUPT);
      jsonParseFree(p);
      return;
    }
    if( sqlite3_value_type(argv[i])==SQLITE_NULL ) continue;
    zPath = (const char*)sqlite3_value_text(argv[i]);
    if( zPath==0 ){
      sqlite3_result_error_nomem(ctx);
",
    ),
    (
        "    if( zPath[0]!='$' ){
      goto json_remove_patherror;
",
        "    if( (i&15)==15 && sqlite3Stopped(p->db) ){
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
