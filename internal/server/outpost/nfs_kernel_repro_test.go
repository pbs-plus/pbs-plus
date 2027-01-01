package outpost

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
	pxar "github.com/pbs-plus/pxar"
	"github.com/pbs-plus/pxar/backupproxy"
	"github.com/pbs-plus/pxar/buzhash"
	"github.com/pbs-plus/pxar/datastore"
	"github.com/pbs-plus/pxar/format"
	"github.com/pbs-plus/pxar/transfer"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/pbs-plus/pbs-plus/internal/pxarmount"
)

// TestKernelNFSOutpostRepro reproduces the CI vfs-outpost failure with a real kernel
// client; gated behind KERNEL_NFS_REPRO=1 because it needs CAP_SYS_ADMIN.
func TestKernelNFSOutpostRepro(t *testing.T) {
	if os.Getenv("KERNEL_NFS_REPRO") == "" {
		t.Skip("set KERNEL_NFS_REPRO=1 (privileged container required)")
	}

	base := t.TempDir()
	port := freeTCPPort(t)

	storeA := reproArchive(t, filepath.Join(base, "storeA"), map[string]string{
		"random1.txt": "random-one",
		"random2.txt": "random-two",
	})
	storeB := reproArchive(t, filepath.Join(base, "storeB"), map[string]string{
		"hello.txt": "hello init\n",
	})
	storeC := reproArchive(t, filepath.Join(base, "storeC"), map[string]string{
		"bare.txt": "bare ro share\n",
	})

	overlayA := filepath.Join(base, "overlayA")
	overlayB := filepath.Join(base, "overlayB")
	_ = os.MkdirAll(overlayA, 0o700)
	_ = os.MkdirAll(overlayB, 0o700)

	stackA := reproStack(t, storeA, overlayA)

	stackB1 := reproStack(t, storeB, overlayB)
	var eo fuse.EntryOut
	mi := &fuse.MkdirIn{Mode: 0o755}
	mi.NodeId = 1
	if st := stackB1.MFS.Mkdir(nil, mi, "made-in-rw", &eo); st != fuse.OK {
		t.Fatalf("mkdir on rw session: %s", st)
	}
	stackB1.Close()

	stackB := reproStack(t, storeB, overlayB)

	bareFS, err := pxarmount.NewPxarFS(reproReader(t, storeC))
	if err != nil {
		t.Fatal(err)
	}

	inst := reproServe(t, port)
	defer func() { _ = inst.Stop() }()

	if err := inst.Attach(Attachment{Name: "share-b", FS: pxarmount.NewNFSFilesystem(stackB.Raw, true)}); err != nil {
		t.Fatal(err)
	}
	if err := inst.Attach(Attachment{Name: "share-a", FS: pxarmount.NewNFSFilesystem(stackA.Raw, true)}); err != nil {
		t.Fatal(err)
	}
	if err := inst.Attach(Attachment{Name: "share-c", FS: pxarmount.NewNFSFilesystem(bareFS, true)}); err != nil {
		t.Fatal(err)
	}

	reproProbe(t, net.JoinHostPort("127.0.0.1", port), "share-a")
	reproProbe(t, net.JoinHostPort("127.0.0.1", port), "share-b")
	fmt.Println("--- shared-connection kernel sequence ---")
	reproKernelSequence(t, net.JoinHostPort("127.0.0.1", port))

	if os.Getenv("KERNEL_NFS_MOUNT") == "" {
		return
	}

	mntA := filepath.Join(base, "clientA")
	mntB := filepath.Join(base, "clientB")
	_ = os.MkdirAll(mntA, 0o755)
	_ = os.MkdirAll(mntB, 0o755)
	addr := net.JoinHostPort("127.0.0.1", port)

	reproMount(t, addr, "share-a", mntA)
	defer func() { _ = exec.CommandContext(t.Context(), "umount", mntA).Run() }()
	reproMount(t, addr, "share-b", mntB)
	defer func() { _ = exec.CommandContext(t.Context(), "umount", mntB).Run() }()

	for _, c := range []struct{ name, dir string }{
		{"client A", mntA}, {"client B", mntB},
	} {
		out, err := exec.CommandContext(t.Context(), "ls", "-la", c.dir).CombinedOutput()
		fmt.Printf("--- %s (%s) ---\n%s err=%v\n", c.name, c.dir, out, err)
	}

	reproCat(t, mntA, "random1.txt")
	reproCat(t, mntB, "hello.txt")

	vols, _ := os.ReadFile("/proc/fs/nfsfs/volumes")
	fmt.Printf("--- /proc/fs/nfsfs/volumes ---\n%s\n", vols)
}

func reproKernelSequence(t *testing.T, addr string) {
	t.Helper()
	client, err := rpc.DialTCP("tcp", addr, false)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	mnt := &nfsc.Mount{Client: client}
	auth := rpc.NewAuthUnix("ci", 0, 0)
	ta, err := mnt.Mount("share-a", auth.Auth())
	if err != nil {
		t.Fatalf("mount a: %v", err)
	}
	fmt.Printf("[seq] mount a ok\n")
	if m, err := ta.Access(".", 0x3f); err != nil {
		t.Errorf("access a: %v", err)
	} else if m&0x23 == 0 {
		t.Errorf("access a granted mask %#x denies reads", m)
	} else {
		fmt.Printf("[seq] access a: mask=%#x\n", m)
	}
	if _, err := ta.ReadDirPlus("."); err != nil {
		fmt.Printf("[seq] readdirplus a: err=%v\n", err)
	} else {
		fmt.Printf("[seq] readdirplus a ok\n")
	}
	tb, err := mnt.Mount("share-b", auth.Auth())
	if err != nil {
		t.Fatalf("mount b: %v", err)
	}
	fmt.Printf("[seq] mount b ok\n")
	if m, err := tb.Access(".", 0x3f); err != nil {
		t.Errorf("access b: %v", err)
	} else if m&0x23 == 0 {
		t.Errorf("access b granted mask %#x denies reads", m)
	} else {
		fmt.Printf("[seq] access b: mask=%#x\n", m)
	}
	for _, tc := range []struct {
		share string
		file  string
	}{{"share-a", "random1.txt"}, {"share-b", "hello.txt"}} {
		var target *nfsc.Target
		if tc.share == "share-a" {
			target = ta
		} else {
			target = tb
		}
		f, err := target.Open("/" + tc.file)
		if err != nil {
			t.Errorf("open %s/%s: %v", tc.share, tc.file, err)
			continue
		}
		buf, err := io.ReadAll(f)
		_ = f.Close()
		if err != nil {
			t.Errorf("read %s/%s: %v", tc.share, tc.file, err)
		} else {
			fmt.Printf("[seq] read %s/%s ok: %q\n", tc.share, tc.file, string(buf))
		}
	}
	if entries, err := tb.ReadDirPlus("."); err != nil {
		fmt.Printf("[seq] readdirplus b: err=%v\n", err)
	} else {
		fmt.Printf("[seq] readdirplus b ok: %d entries\n", len(entries))
	}
	reproDumpAccessReply(t, client, ta, ".")

	tc2, err := mnt.Mount("share-c", auth.Auth())
	if err != nil {
		t.Fatalf("mount c: %v", err)
	}
	fmt.Printf("[seq] mount c ok\n")
	cf, err := tc2.Open("/bare.txt")
	if err != nil {
		t.Errorf("open share-c/bare.txt: %v", err)
	} else {
		buf, rerr := io.ReadAll(cf)
		_ = cf.Close()
		if rerr != nil {
			t.Errorf("read share-c/bare.txt: %v", rerr)
		} else {
			fmt.Printf("[seq] read share-c/bare.txt ok: %q\n", string(buf))
		}
	}
	if entries, err := tc2.ReadDirPlus("."); err != nil {
		t.Errorf("readdirplus c: %v", err)
	} else {
		fmt.Printf("[seq] readdirplus c ok: %d entries\n", len(entries))
	}
}

func reproDumpAccessReply(t *testing.T, client *rpc.Client, target *nfsc.Target, path string) {
	t.Helper()
	_, fh, err := target.Lookup(path)
	if err != nil {
		t.Fatal(err)
	}
	type accessArgs struct {
		rpc.Header
		FH     []byte
		Access uint32
	}
	res, err := client.Call(&accessArgs{
		Rpcvers: 2, Prog: 100003, Vers: 3, Proc: 4, Cred: rpc.NewAuthUnix("ci", 0, 0).Auth(), Verf: rpc.AuthNull,
		FH: fh, Access: 0x3f,
	})
	dump := new(bytes.Buffer)
	_ = xdr.Write(dump, &accessArgs{
		Rpcvers: 2, Prog: 100003, Vers: 3, Proc: 4, Cred: rpc.NewAuthUnix("ci", 0, 0).Auth(), Verf: rpc.AuthNull,
		FH: fh, Access: 0x3f,
	})
	fmt.Printf("[raw] marshaled request (%d bytes): %x\n", dump.Len(), dump.Bytes())
	if err != nil {
		t.Fatalf("raw access call: %v", err)
	}
	body, _ := io.ReadAll(res)
	fmt.Printf("[raw] access(0x3f) reply (%d bytes): %x\n", len(body), body)
	for i := 0; i+4 <= len(body); i += 4 {
		fmt.Printf("[raw]   +%03d: %08x (%d)\n", i, binary.BigEndian.Uint32(body[i:i+4]), binary.BigEndian.Uint32(body[i:i+4]))
	}
}

func reproProbe(t *testing.T, addr, share string) {
	t.Helper()
	client, err := rpc.DialTCP("tcp", addr, false)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	mnt := &nfsc.Mount{Client: client}
	target, err := mnt.Mount(share, rpc.AuthNull)
	if err != nil {
		fmt.Printf("[%s] mount: err=%v\n", share, err)
		return
	}
	fmt.Printf("[%s] mount: ok\n", share)
	if mask, err := target.Access(".", 0x3f); err != nil {
		fmt.Printf("[%s] access(.): err=%v\n", share, err)
	} else {
		fmt.Printf("[%s] access(.): mask=%#x\n", share, mask)
	}
	if _, _, err := target.Lookup(".."); err != nil {
		fmt.Printf("[%s] lookup(..): err=%v\n", share, err)
	} else {
		fmt.Printf("[%s] lookup(..): ok\n", share)
	}
	if entries, err := target.ReadDirPlus("."); err != nil {
		fmt.Printf("[%s] readdirplus(.): err=%v\n", share, err)
	} else {
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		fmt.Printf("[%s] readdirplus(.): %v\n", share, names)
		for _, e := range entries {
			if _, _, err := target.Lookup(e.Name()); err != nil {
				fmt.Printf("[%s] lookup(%s): err=%v\n", share, e.Name(), err)
			}
		}
	}
}

func reproMount(t *testing.T, addr, share, mnt string) {
	t.Helper()
	_, port, _ := net.SplitHostPort(addr)
	opts := "nfsvers=3,proto=tcp,mountproto=tcp,port=" + port + ",mountport=" + port + ",nolock,noacl,ro,soft,timeo=50,retrans=2"
	cmd := exec.CommandContext(t.Context(), "mount", "-t", "nfs", "-o", opts, addr+":/"+share, mnt)
	if os.Getenv("STRACE_MOUNT") != "" {
		cmd = exec.CommandContext(t.Context(), "strace", "-f", "-o", "/work/strace-"+share+".out", "mount", "-t", "nfs", "-o", opts, addr+":/"+share, mnt)
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("mount %s: %v\n%s", share, err, out)
	}
}

func reproCat(t *testing.T, dir, name string) {
	t.Helper()
	out, err := exec.CommandContext(t.Context(), "cat", filepath.Join(dir, name)).CombinedOutput()
	fmt.Printf("--- cat %s/%s ---\n%s err=%v\n", dir, name, out, err)
}

func freeTCPPort(t *testing.T) string {
	t.Helper()
	var lc net.ListenConfig
	l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	_, port, _ := net.SplitHostPort(l.Addr().String())
	return port
}

func reproServe(t *testing.T, port string) *nfsInstance {
	t.Helper()
	d := nfsDriver{}
	inst, err := d.Start(t.Context(), Outpost{
		Name:       "repro",
		ListenAddr: net.JoinHostPort("0.0.0.0", port),
	})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	ninst, ok := inst.(*nfsInstance)
	if !ok {
		t.Fatalf("unexpected instance type %T", inst)
	}
	return ninst
}

func reproStack(t *testing.T, storeDir, overlay string) *pxarmount.Stack {
	t.Helper()
	stack, err := pxarmount.BuildStack(pxarmount.MountConfig{
		PBSStore:   storeDir,
		Reader:     reproReader(t, storeDir),
		BackingDir: overlay,
	})
	if err != nil {
		t.Fatalf("BuildStack: %v", err)
	}
	return stack
}

func reproReader(t *testing.T, storeDir string) *transfer.SplitReader {
	t.Helper()
	meta, err := os.ReadFile(filepath.Join(storeDir, "root.mpxar.didx"))
	if err != nil {
		t.Fatal(err)
	}
	payload, err := os.ReadFile(filepath.Join(storeDir, "root.ppxar.didx"))
	if err != nil {
		t.Fatal(err)
	}
	store, err := datastore.NewChunkStore(storeDir)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := transfer.NewSplitReader(meta, payload, datastore.NewChunkStoreSource(store))
	if err != nil {
		t.Fatal(err)
	}
	return reader
}

func reproArchive(t *testing.T, storeDir string, files map[string]string) string {
	t.Helper()
	if err := os.MkdirAll(storeDir, 0o755); err != nil {
		t.Fatal(err)
	}
	config, _ := buzhash.NewConfig(4096)
	ls, err := backupproxy.NewLocalStore(storeDir, config, false)
	if err != nil {
		t.Fatal(err)
	}
	sess, err := ls.StartSession(context.TODO(), backupproxy.BackupConfig{
		BackupType: datastore.BackupVM,
		BackupID:   filepath.Base(storeDir),
	})
	if err != nil {
		t.Fatal(err)
	}

	writer := transfer.NewSessionWriter(context.TODO(), sess, "root.mpxar.didx", "root.ppxar.didx")
	rootMeta := pxar.DirMetadata(0o755).Build()
	if err := writer.Begin(&rootMeta, transfer.Options{Format: format.FormatVersion2}); err != nil {
		t.Fatal(err)
	}
	for name, content := range files {
		fileMeta := pxar.FileMetadata(0o644).Build()
		if err := writer.WriteEntry(&pxar.Entry{
			Path:     name,
			Kind:     pxar.KindFile,
			Metadata: fileMeta,
			FileSize: uint64(len(content)),
		}, []byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Finish(); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Finish(context.TODO()); err != nil {
		t.Fatal(err)
	}
	return storeDir
}
