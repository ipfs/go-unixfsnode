package hamt

// adapted from https://github.com/ipfs/go-unixfs/blob/master/hamt/util_test.go

import (
	"testing"

	"github.com/ipfs/go-cid"
	dagpb "github.com/ipld/go-codec-dagpb"
	cidlink "github.com/ipld/go-ipld-prime/linking/cid"
)

func TestHashBitsEvenSizes(t *testing.T) {
	buf := []byte{255, 127, 79, 45, 116, 99, 35, 17}
	hb := hashBits{b: buf}

	for _, v := range buf {
		if a, _ := hb.Next(8); a != int(v) {
			t.Fatalf("got wrong numbers back: expected %d, got %d", v, a)
		}
	}
}

func TestHashBitsOverflow(t *testing.T) {
	buf := []byte{255}
	hb := hashBits{b: buf}

	for i := range 8 {
		bit, err := hb.Next(1)
		if err != nil {
			t.Fatalf("got %d bits back, expected 8: %s", i, err)
		}
		if bit != 1 {
			t.Fatal("expected all one bits")
		}
	}
	_, err := hb.Next(1)
	if err == nil {
		t.Error("overflowed the bit vector")
	}
}

func TestHashBitsUneven(t *testing.T) {
	buf := []byte{255, 127, 79, 45, 116, 99, 35, 17}
	hb := hashBits{b: buf}

	v, _ := hb.Next(4)
	if v != 15 {
		t.Fatal("should have gotten 15: ", v)
	}

	v, _ = hb.Next(4)
	if v != 15 {
		t.Fatal("should have gotten 15: ", v)
	}

	if v, _ := hb.Next(3); v != 3 {
		t.Fatalf("expected 3, but got %b", v)
	}
	if v, _ := hb.Next(3); v != 7 {
		t.Fatalf("expected 7, but got %b", v)
	}
	if v, _ := hb.Next(3); v != 6 {
		t.Fatalf("expected 6, but got %b", v)
	}

	if v, _ := hb.Next(15); v != 20269 {
		t.Fatalf("expected 20269, but got %b (%d)", v, v)
	}
}

func TestMatchKeyInvalidLinkName(t *testing.T) {
	c, err := cid.Decode("bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi")
	if err != nil {
		t.Fatal(err)
	}

	// Link without Name field
	b1 := dagpb.Type.PBLink.NewBuilder()
	m1, _ := b1.BeginMap(1)
	_ = m1.AssembleKey().AssignString("Hash")
	_ = m1.AssembleValue().AssignLink(cidlink.Link{Cid: c})
	_ = m1.Finish()
	noNameLink := b1.Build().(dagpb.PBLink)
	if MatchKey(noNameLink, "foo", 2) {
		t.Fatalf("expected false for link without Name")
	}

	// Link with Name shorter than maxPadLen
	b2 := dagpb.Type.PBLink.NewBuilder()
	m2, _ := b2.BeginMap(2)
	_ = m2.AssembleKey().AssignString("Hash")
	_ = m2.AssembleValue().AssignLink(cidlink.Link{Cid: c})
	_ = m2.AssembleKey().AssignString("Name")
	_ = m2.AssembleValue().AssignString("A")
	_ = m2.Finish()
	shortNameLink := b2.Build().(dagpb.PBLink)
	if MatchKey(shortNameLink, "foo", 2) {
		t.Fatalf("expected false for link with Name shorter than maxPadLen")
	}
}
