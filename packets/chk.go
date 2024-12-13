package packets

import (
	"crypto/rand"
	"log"

	blst "github.com/supranational/blst/bindings/go"
)

// PublicKey is a type alias for the BLS public key
// Signature is a type alias for the BLS signature
// AggregateSignature and AggregatePublicKey are provided for potential future use

type PublicKeyMinSig = blst.P2Affine
type SignatureMinSig = blst.P1Affine
type AggregateSignatureMinSig = blst.P1Aggregate
type AggregatePublicKeyMinSig = blst.P2Aggregate

// GenerateKeyPair generates a BLS secret key and public key using a random IKM (initial keying material).
func GenerateKeyPair() (*blst.SecretKey, *PublicKeyMinSig) {
	var ikm [32]byte
	_, err := rand.Read(ikm[:])
	if err != nil {
		log.Fatalf("Failed to generate random IKM: %v", err)
	}

	// Generate the secret key from the IKM
	secret := blst.KeyGen(ikm[:])
	public := new(PublicKeyMinSig).From(secret)
	return secret, public
}

// SignPayload signs a payload using the BLS secret key.
func SignPayload(secret *blst.SecretKey, payload []byte) []byte {
	var dstMinSig = []byte("BLS_SIG_BLS12381G1_XMD:SHA-256_SSWU_RO_NUL_")
	sig := new(SignatureMinSig).Sign(secret, payload, dstMinSig)
	return sig.Compress()
}

// VerifyPayloadSignature verifies the BLS signature of a payload.
func VerifyPayloadSignature(pk []byte, payload []byte, signature []byte) bool {
	var dstMinSig = []byte("BLS_SIG_BLS12381G1_XMD:SHA-256_SSWU_RO_NUL_")
	sig := new(SignatureMinSig)
	// if err := sig.Uncompress(signature); err != nil {
	// 	log.Printf("Error decompressing signature: %v", err)
	// 	return false
	// }
	// return sig.Verify(true, public, true, payload, []byte(blsDomain))
	return sig.VerifyCompressed(signature, true, pk, true, payload, dstMinSig)
}
