package com.xy.ss.demo.volcengine;

public class MaxSquare {

  public static void main(String[] args) {
    String[][] matrix = {{"1","0","1","0","0"},{"1","0","1","1","1"},{"1","1","1","1","1"},{"1","0","0","1","0"}};
  }

  /**
   * 暴力破解法：遍历节点
   * @return
   */
  public int forceGetResult(String[][] matrix) {
    for(int i = 0; i < matrix.length; i++) {
      for(int j = 0; j < matrix[i].length; j++) {
        if(matrix[i][j].equals("0")) {
          continue;
        }
        int height = getHeight(i, j, matrix);
        while (height > 0) {
          height--;
        }
      }
    }
    return 0;
  }

  private int getHeight(int i, int j, String[][] matrix) {
    int height = 1;
    for(int start = i+1;start < matrix.length;start++) {
      if(matrix[start][j].equals("1")) {
        height++;
      }
    }
    return height;
  }

  private int getWidth(int i, int j, int height, String[][] matrix) {
    for(int start = i+1;start < matrix[0].length;start++) {
    }
    return 10;
  }


  public int getResult(String[][] matrix) {
    return 0;
  }

  private int getArea(int[] left, int[] right) {
    return (right[0] - left[0] + 1) * (right[1] - left[1] + 1);
  }

  private boolean checkIsSquare(int[] left, int[] right, String[][] matrix) {
    for(int i = left[0]; i < right[0]; i++) {
      for(int j = left[1]; j < right[1]; j++) {
        if(matrix[i][j].equals("0")) {
          return false;
        }
      }
    }
    return true;
  }

}
