package UA_SD.WM_Central;

import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Base64;

public class Cifrado {
    private static final String ALGORITHM = "AES/GCM/NoPadding";
    private static final int IV_LENGTH = 12;
    private static final int TAG_LENGTH_BIT = 128;
    //Cifra un texto con AES-GCm y un IV aletorio nuevo y devuleve base64 con el IV + texto cifrado + el tag.
    public static String encrypt(String plainText,String claveBase64) throws Exception {
        SecretKey key = new SecretKeySpec(Base64.getDecoder().decode(claveBase64), "AES");
        byte[] iv = new byte[IV_LENGTH];
        new SecureRandom().nextBytes(iv);

        Cipher cipher = Cipher.getInstance(ALGORITHM);
        GCMParameterSpec spec = new GCMParameterSpec(TAG_LENGTH_BIT, iv);
        cipher.init(Cipher.ENCRYPT_MODE, key, spec);

        // cipher.doFinal devuelve: [texto cifrado + tag GCM de 16 bytes]
        byte[] cipherTextWithTag = cipher.doFinal(plainText.getBytes(StandardCharsets.UTF_8));

        // Guardamos IV + (texto cifrado + tag) en un solo array
        ByteBuffer buffer = ByteBuffer.allocate(iv.length + cipherTextWithTag.length);
        buffer.put(iv);
        buffer.put(cipherTextWithTag);

        return Base64.getEncoder().encodeToString(buffer.array());
    }
    //Separa el iv ,descifra y comprueba el tag, si la clave no es la buena o el mensaje se ha modificado ,lanza una exxcepcion.
    public static String decrypt(String base64Payload, String claveBase64) throws Exception {
        SecretKey key = new SecretKeySpec(Base64.getDecoder().decode(claveBase64), "AES");
        byte[] decoded = Base64.getDecoder().decode(base64Payload);

        ByteBuffer buffer = ByteBuffer.wrap(decoded);
        byte[] iv = new byte[IV_LENGTH];
        buffer.get(iv);

        byte[] cipherTextWithTag = new byte[buffer.remaining()];
        buffer.get(cipherTextWithTag);

        Cipher cipher = Cipher.getInstance(ALGORITHM);
        GCMParameterSpec spec = new GCMParameterSpec(TAG_LENGTH_BIT, iv);
        cipher.init(Cipher.DECRYPT_MODE, key, spec);

        byte[] plainBytes = cipher.doFinal(cipherTextWithTag);
        return new String(plainBytes, StandardCharsets.UTF_8);
    }


}
