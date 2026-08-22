from pathlib import Path

p = Path(r'E:\project\mitLab\src\raft\raft.go')
s = p.read_text(encoding='utf-8')


def rep(old, new, label):
    global s
    n = s.count(old)
    if n != 1:
        raise SystemExit('FAIL {}: {} matches'.format(label, n))
    s = s.replace(old, new, 1)


rep('\t"sync/atomic"\n',
    '\t"sync/atomic"\n\t"fmt"\n',
    'fmt-import')

rep('func (rf *Raft) becomeLeader() {\n\trf.character = Leader',
    'func (rf *Raft) becomeLeader() {\n\tif len(rf.logs)-1 >= 5 { fmt.Printf("DBG elected me=%d term=%d lastIdx=%d lastTerm=%d\\n", rf.me, rf.currentTerm, len(rf.logs)-1, rf.logs[len(rf.logs)-1].Term) }\n\trf.character = Leader',
    'elected')

rep('\tif majorityIndex > len(rf.logs)-1 {\n\t\treturn\n\t}\n\tif majorityIndex > rf.commitIndex && rf.logs[majorityIndex].Term == rf.currentTerm {',
    '\tif majorityIndex > len(rf.logs)-1 {\n\t\treturn\n\t}\n\tif majorityIndex > rf.commitIndex && rf.logs[majorityIndex].Term == rf.currentTerm {\n\t\tif majorityIndex >= 5 { fmt.Printf("DBG commit me=%d term=%d idx=%d cmd=%v match=%v\\n", rf.me, rf.currentTerm, majorityIndex, rf.logs[majorityIndex].Command, match) }',
    'commit')

rep('\tindex := len(rf.logs)\n\tterm := rf.currentTerm\n',
    '\tindex := len(rf.logs)\n\tterm := rf.currentTerm\n\tif command == 16 || command == 17 { fmt.Printf("DBG start me=%d term=%d idx=%d cmd=%v\\n", rf.me, rf.currentTerm, index, command) }\n',
    'start')

rep('\t\trf.logs = append(rf.logs[:args.PrevLogIndex+1], args.Entries...)',
    '\t\tif args.PrevLogIndex+1 >= 5 { fmt.Printf("DBG overwrite me=%d term=%d idx=%d old=%v new=%v\\n", rf.me, args.Term, args.PrevLogIndex+1, rf.logs[args.PrevLogIndex+1].Command, args.Entries[0].Command) }\n\t\trf.logs = append(rf.logs[:args.PrevLogIndex+1], args.Entries...)',
    'overwrite')

rep('\tif args.LastLogTerm < myLastTerm || (args.LastLogTerm == myLastTerm && args.LastLogIndex < len(rf.logs)-1) {',
    '\tif args.LastLogTerm < myLastTerm || (args.LastLogTerm == myLastTerm && args.LastLogIndex < len(rf.logs)-1) {\n\t\tif args.LastLogIndex >= 5 || len(rf.logs)-1 >= 5 { fmt.Printf("DBG refuse me=%d cand=%d candIdx=%d candTerm=%d myIdx=%d myTerm=%d\\n", rf.me, args.CandidateIndex, args.LastLogIndex, args.LastLogTerm, len(rf.logs)-1, myLastTerm) }',
    'refuse')

p.write_text(s, encoding='utf-8')
print('debug patch applied')
