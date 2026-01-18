import os
import cv2
import numpy as np
import torch
import glob
from ultralytics import YOLO

# ==========================================
#   CONFIGURATION
# ==========================================
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
INPUT_DIR = os.path.join(SCRIPT_DIR, "mission_evidence")
OUTPUT_DIR = os.path.join(SCRIPT_DIR, "xai_report")
MODEL_PATH = os.path.join(SCRIPT_DIR, "best.pt")

if not os.path.exists(OUTPUT_DIR): os.makedirs(OUTPUT_DIR)

# ==========================================
#   BIO-SELECTIVE XAI ENGINE
# ==========================================
class BioSelectiveXai:
    def __init__(self, model_path):
        print(f" [🧠] Loading Forensic Model: {model_path}")
        self.yolo = YOLO(model_path)
        self.model = self.yolo.model
        # Target the last C2f layer for rich texture features
        self.target_layer = self.model.model[-2]
        self.activations = None

    def hook_fn(self, module, input, output):
        self.activations = output

    def create_artifact_mask(self, img):
        """
        Creates a mask that identifies 'Organic' areas and hides 'Digital' overlays.
        It filters out the Pink/Blue bounding boxes and White text.
        """
        hsv = cv2.cvtColor(img, cv2.COLOR_BGR2HSV)
        
        # 1. Define colors to REMOVE (The Bounding Boxes)
        # Pink/Magenta (Standard YOLO Box)
        lower_pink = np.array([140, 50, 50])
        upper_pink = np.array([170, 255, 255])
        mask_pink = cv2.inRange(hsv, lower_pink, upper_pink)

        # Blue (Morningglory Box)
        lower_blue = np.array([100, 150, 0])
        upper_blue = np.array([140, 255, 255])
        mask_blue = cv2.inRange(hsv, lower_blue, upper_blue)

        # White (Text Labels) - High Value, Low Saturation
        lower_white = np.array([0, 0, 200])
        upper_white = np.array([180, 55, 255])
        mask_white = cv2.inRange(hsv, lower_white, upper_white)

        # Combine all "Digital Noise"
        digital_noise = cv2.bitwise_or(mask_pink, mask_blue)
        digital_noise = cv2.bitwise_or(digital_noise, mask_white)

        # Dilate slightly to cover edges of text/lines
        kernel = np.ones((3,3), np.uint8)
        digital_noise = cv2.dilate(digital_noise, kernel, iterations=2)

        # Invert: We want 1.0 for Background/Plant, 0.0 for Boxes
        clean_mask = cv2.bitwise_not(digital_noise)
        
        # Convert to float 0.0-1.0
        return clean_mask.astype(np.float32) / 255.0

    def generate_heatmap(self, img_path):
        img = cv2.imread(img_path)
        if img is None: return None
        original_img = img.copy()

        # 1. PREPARE IMAGE
        img_tensor = cv2.resize(img, (640, 640))
        img_tensor = img_tensor.transpose((2, 0, 1))
        img_tensor = np.ascontiguousarray(img_tensor)
        img_tensor = torch.from_numpy(img_tensor).float() / 255.0
        img_tensor = img_tensor.unsqueeze(0)

        # 2. CAPTURE NEURAL ACTIVATIONS
        handle = self.target_layer.register_forward_hook(self.hook_fn)
        with torch.no_grad():
            self.model(img_tensor)
        handle.remove()

        # 3. COMPUTE EIGEN-CAM
        feature_map = self.activations
        # Squash channels: Find "Energy" per pixel
        heatmap = torch.sum(torch.abs(feature_map), dim=1).squeeze()
        heatmap = heatmap - torch.min(heatmap)
        heatmap = heatmap / (torch.max(heatmap) + 1e-7)
        heatmap = heatmap.numpy()
        
        # Resize to original resolution
        heatmap = cv2.resize(heatmap, (img.shape[1], img.shape[0]))

        # 4. APPLY BIO-SELECTIVE FILTER (The Magic Step)
        # Get the mask that removes boxes/text
        artifact_mask = self.create_artifact_mask(img)
        
        # Force heatmap to ZERO on the boxes
        guided_heatmap = heatmap * artifact_mask

        # 5. ENHANCE CONTRAST (Focus on the 'Hottest' 50%)
        # This removes weak background noise (dirt/shadows)
        threshold = np.percentile(guided_heatmap[guided_heatmap > 0], 50)
        guided_heatmap[guided_heatmap < threshold] = 0
        
        # Re-normalize
        if np.max(guided_heatmap) > 0:
            guided_heatmap = guided_heatmap / np.max(guided_heatmap)

        # 6. RENDER
        heatmap_uint8 = np.uint8(255 * guided_heatmap)
        colormap = cv2.applyColorMap(heatmap_uint8, cv2.COLORMAP_JET)
        
        # Black out the cold areas in the colormap for a cleaner look
        colormap[guided_heatmap == 0] = 0

        # Overlay: 100% Original Image + Colored Heatmap on top
        # We use 'add' instead of 'addWeighted' to make the weed pop
        superimposed = cv2.add(original_img, colormap)
        
        # Create Side-by-Side
        final_output = np.hstack((original_img, superimposed))
        return final_output

def main():
    print("========================================")
    print("   🔬 BIO-SELECTIVE XAI ANALYZER       ")
    print("========================================")
    
    if not os.path.exists(MODEL_PATH):
        print(" [❌] best.pt not found.")
        return

    engine = BioSelectiveXai(MODEL_PATH)
    images = glob.glob(os.path.join(INPUT_DIR, "*.jpg"))
    
    print(f" [📂] Processing {len(images)} evidence files...")

    for i, img_path in enumerate(images):
        filename = os.path.basename(img_path)
        try:
            result_img = engine.generate_heatmap(img_path)
            if result_img is not None:
                # Add Professional Labels
                h, w, _ = result_img.shape
                cv2.putText(result_img, "RAW INPUT (W/ OVERLAY)", (20, 50), 
                           cv2.FONT_HERSHEY_SIMPLEX, 0.8, (255, 255, 255), 2)
                cv2.putText(result_img, "NEURAL ACTIVATION (BIO-FILTERED)", (w//2 + 20, 50), 
                           cv2.FONT_HERSHEY_SIMPLEX, 0.8, (255, 255, 255), 2)
                
                save_path = os.path.join(OUTPUT_DIR, f"XAI_{filename}")
                cv2.imwrite(save_path, result_img)
                print(f" [✅] Generated: XAI_{filename}")
        except Exception as e:
            print(f" [⚠️] Failed: {e}")

    print("========================================")
    print(" [🎉] ANALYSIS COMPLETE.")

if __name__ == "__main__":
    main()